mod bodies;
pub mod events;
pub(in crate::conn) mod frames;
mod retry;
pub(crate) use bodies::Policy;
use bodies::{Commit as _, Packet};

use crate::security::crypto::error;
use std::time;

use crate::conn::wire::path;
use crate::conn::{self, machine};
use crate::proto::recovery::pmtud;
use crate::runtime::mux::auth::Boundary;
use crate::stream;
use crate::wire::packet::{self, long, short};
use crate::wire::stream::Initiator;
use path::{local, reset};

pub(in crate::conn) enum Effect {
    Reset(reset::Token),
    Retry,
}

pub(in crate::conn) fn receive<
    'd,
    A: Boundary,
    const DOMAIN: u8,
    B: stream::Recv,
    const TRACKED: usize,
    P,
    S,
    J: Copy,
    F: Copy,
    E: events::Sink<J, F>,
>(
    input: &mut conn::Machine<'d, DOMAIN, B, TRACKED>,
    work: &mut conn::Workspace,
    route: (Option<local::Key>, A::Peer),
    mut packet: long::Datagram<P>,
    policy: S,
    now: time::Instant,
    mut observer: events::Datagram<'_, J, F, E>,
) -> (Result<(), conn::Error>, Option<Effect>)
where
    P: long::Buffer,
    for<'p> &'p mut P: long::Sequence,
    S: Policy<P, B>,
{
    let mut token = None;
    let result = 'receive: {
        let terminal = match input.try_terminal(now) {
            Ok(terminal) => terminal,
            Err(error) => break 'receive Err(conn::Error::Timing(error)),
        };
        token = reset::Token::from_tail(packet.as_ref());
        if terminal {
            input.mark(conn::Effects::LIFECYCLE);
            if input.protocol.egress.lifecycle.state != conn::State::Closing
                || !input.protocol.path.ingress().is_active()
            {
                break 'receive Ok(());
            }
        }
        let bytes = packet.as_ref();
        let Some(&first) = bytes.first() else {
            break 'receive Ok(());
        };
        let len = bytes.len();
        if len > pmtud::MAX_PMTU as usize {
            token = None;
            break 'receive Err(conn::Error::PacketCeiling);
        }
        if !input.protocol.egress.activity.peer_address_validated
            && let Some(credit) = input.protocol.path.ingress().credit(len)
        {
            let received = input
                .protocol
                .egress
                .activity
                .amplification_received
                .checked_add(credit.bytes() as u64);
            let outer = input
                .protocol
                .egress
                .activity
                .outer_amplification_received
                .checked_add(credit.outer_bytes() as u64);
            if let (Some(received), Some(outer)) = (received, outer) {
                input.protocol.egress.activity.amplification_received = received;
                input.protocol.egress.activity.outer_amplification_received = outer;
            }
            input.mark(conn::Effects::TRANSMIT);
        }
        if first & packet::FIXED_BIT == 0 {
            reset_tail(input, &mut token);
            break 'receive Ok(());
        }
        let accept = matches!(input.peer.local, Initiator::Client) || long::is_initial_size(len);
        if let Some(initial) = packet.initial() {
            token = None;
            let initial = match initial {
                Ok(initial) => initial,
                Err(error) => break 'receive Err(conn::Error::Long(error)),
            };
            if let Err(error) = S::Prefix::from(policy).try_process::<A, DOMAIN, TRACKED, J, F, E>(
                Packet::long(initial, now),
                input,
                work,
                route,
                &mut observer,
            ) {
                break 'receive Err(error);
            }
        }
        let mut packet = packet.into_inner();
        let mut prior = Ok(());
        'packets: while let Some(&first) = packet.as_ref().first() {
            if matches!(
                input.protocol.egress.lifecycle.state,
                conn::State::Draining | conn::State::Closed
            ) {
                break;
            }
            let closing = input.protocol.egress.lifecycle.state.is_closing();
            if first & 0x80 == 0 {
                if first & 0x40 == 0 {
                    break;
                }
                let pto = match input.try_pto() {
                    Ok((_, pto)) => pto,
                    Err(error) => {
                        break 'receive fail_packet(input, &mut token, error.into());
                    }
                };
                let cid = input.protocol.path.local.id();
                let width = cid.as_ref_id().length();
                let next = conn::Epoch::Application
                    .bind(&input.receive.packet_numbers.spaces)
                    .expected_pn();
                let Some(key) = input.protocol.handshake.keys.read() else {
                    break;
                };
                let sealed = match short::Protected::parse(packet, width) {
                    Ok(sealed) => sealed,
                    Err(fail) => {
                        let (_, error) = fail.into_parts();
                        break 'receive fail_packet(input, &mut token, conn::Error::Short(error));
                    }
                };
                let opened = match key.open(sealed, next, now, pto, !closing) {
                    Ok(opened) => opened,
                    Err(fail) => {
                        let (_, error) = fail.into_parts();
                        break 'receive fail_packet(input, &mut token, error);
                    }
                };
                if !closing {
                    input.protocol.handshake.keys.drop_early();
                }
                token = None;
                if let Err(error) = policy.try_process::<A, DOMAIN, TRACKED, J, F, E>(
                    Packet::one_rtt(opened, now, pto),
                    input,
                    work,
                    route,
                    &mut observer,
                ) {
                    break 'receive Err(error);
                }
                break;
            }
            if first & 0x30 == 0x30 {
                let result = if closing {
                    Ok(())
                } else {
                    match retry::receive::<A, DOMAIN, B, TRACKED>(
                        input,
                        packet.as_ref(),
                        route.1,
                        &mut token,
                    ) {
                        Ok(retry::Outcome::Accepted) => {
                            return (prior.map_err(conn::Error::Crypto), Some(Effect::Retry));
                        }
                        Ok(retry::Outcome::Ignored) => Ok(()),
                        Err(error) => Err(error),
                    }
                };
                break 'receive match reset_tail(input, &mut token) {
                    machine::Reset::Accept => Ok(()),
                    machine::Reset::Ignore => {
                        result.and_then(|()| prior.map_err(conn::Error::Crypto))
                    }
                };
            }
            let long = match long::Sequence::first(&mut packet) {
                Ok(long) => long,
                Err(error) => {
                    break 'receive fail_packet(input, &mut token, conn::Error::Long(error));
                }
            };
            if (matches!(input.peer.local, Initiator::Client)
                || matches!(&long, long::Parsed::Initial(_)))
                && input
                    .protocol
                    .path
                    .origin
                    .peer_first_scid
                    .as_ref()
                    .is_some_and(|peer| peer.as_ref_id() != long.scid_ref())
            {
                continue;
            }
            let keys = &mut input.protocol.handshake.keys;
            let spaces = &input.receive.packet_numbers.spaces;
            let failure = 'decrypt: {
                let packet = match long {
                    long::Parsed::Initial(long) if accept => {
                        let Some(key) = keys.initial() else {
                            continue 'packets;
                        };
                        let peer = (!closing
                            && matches!(input.peer.local, Initiator::Client)
                            && input.protocol.path.origin.peer_first_scid.is_none())
                        .then(|| long.scid());
                        let open = match key.decrypt(long, spaces, &mut prior) {
                            Ok(open) => open,
                            Err(error) => break 'decrypt error,
                        };
                        if let Some(cid) = peer {
                            if let Err(error) = input.protocol.path.set_peer::<A>(cid, route.1) {
                                token = None;
                                break 'receive Err(error);
                            }
                            input.mark(conn::Effects::TRANSMIT);
                        }
                        Packet::long(open, now)
                    }
                    long::Parsed::Initial(_) => continue 'packets,
                    long::Parsed::ZeroRtt(long) => {
                        let Some(key) = keys.early() else {
                            continue 'packets;
                        };
                        match key.decrypt(long, spaces, &mut prior) {
                            Ok(open) => Packet::long(open, now),
                            Err(error) => break 'decrypt error,
                        }
                    }
                    long::Parsed::Handshake(long) => {
                        let Some(key) = keys.handshake() else {
                            continue 'packets;
                        };
                        let open = match key.decrypt(long, spaces, &mut prior) {
                            Ok(open) => open,
                            Err(error) => break 'decrypt error,
                        };
                        if !closing && !input.protocol.egress.activity.peer_address_validated {
                            input.protocol.egress.activity.peer_address_validated = true;
                            input.mark(conn::Effects::TRANSMIT);
                        }
                        Packet::long(open, now)
                    }
                };
                let result = S::Prefix::from(policy).try_process::<A, DOMAIN, TRACKED, J, F, E>(
                    packet,
                    input,
                    work,
                    route,
                    &mut observer,
                );
                token = None;
                if let Err(error) = result {
                    break 'receive Err(error);
                }
                continue 'packets;
            };
            if let Some(error) = failure {
                break 'receive fail_packet(input, &mut token, error);
            }
        }
        match reset_tail(input, &mut token) {
            machine::Reset::Accept => Ok(()),
            machine::Reset::Ignore => prior.map_err(conn::Error::Crypto),
        }
    };
    (result, token.map(Effect::Reset))
}

fn reset_tail<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
    input: &mut conn::Machine<'d, DOMAIN, B, TRACKED>,
    token: &mut Option<reset::Token>,
) -> machine::Reset {
    let Some(tail) = *token else {
        return machine::Reset::Ignore;
    };
    let outcome = input.reset(None, tail);
    if matches!(outcome, machine::Reset::Accept) {
        *token = None;
        input.mark(conn::Effects::LIFECYCLE);
    }
    outcome
}

/// Authenticated protocol failures retain their exact error, not the reset tail.
fn fail_packet<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
    input: &mut conn::Machine<'d, DOMAIN, B, TRACKED>,
    token: &mut Option<reset::Token>,
    error: conn::Error,
) -> Result<(), conn::Error> {
    if matches!(
        error,
        conn::Error::Short(_)
            | conn::Error::Long(_)
            | conn::Error::AeadLimitReached
            | conn::Error::Crypto(
                error::Error::Decrypt(_)
                    | error::Error::HeaderDecrypt(_)
                    | error::Error::Sample { .. }
                    | error::Error::Number { .. }
            )
    ) {
        if matches!(reset_tail(input, token), machine::Reset::Accept) {
            return Ok(());
        }
    } else {
        *token = None;
    }
    input.reject(&error);
    Err(error)
}
