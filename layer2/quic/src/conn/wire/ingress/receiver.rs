use crate::conn::wire::ingress::events;
use std::time;

use crate::conn::wire::{ingress, path};
use crate::conn::{self, machine};
use crate::proto::recovery::pmtud;
use crate::wire::packet::{self, long, short};
use crate::wire::stream::Initiator;
use crate::{security::crypto, stream};
use ingress::bodies;
use long::sequence::{self, Sequence as _};
use path::reset;

impl<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>
    conn::Machine<'d, DOMAIN, B, TRACKED>
{
    pub(crate) fn receive<P, S, J: Copy, F: Copy, E: events::Sink<J, F>>(
        &mut self,
        work: &mut conn::Workspace,
        route: Option<path::LocalCidKey>,
        mut packet: long::Datagram<P>,
        policy: S,
        now: time::Instant,
        sink: &mut E,
        identity: J,
        from: F,
        wire_len: usize,
    ) -> ingress::Received
    where
        P: long::Buffer,
        for<'p> &'p mut P: sequence::Sequence,
        S: bodies::Policy<P, B>,
        for<'p> S: bodies::Policy<<&'p mut P as sequence::Sequence>::First, B>,
    {
        let mut token = None;
        let input = self;
        let result = 'receive: {
            let terminal = match input.try_terminal(now) {
                Ok(terminal) => terminal,
                Err(error) => break 'receive Err(conn::Error::Timing(error)),
            };
            token = reset::Token::from_tail(packet.as_ref());
            if terminal {
                input.mark(conn::Effects::LIFECYCLE);
                if input.egress.lifecycle.state != conn::State::Closing
                    || !input.path.ingress().is_active()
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
            if !input.egress.activity.peer_address_validated
                && let Some(credit) = input.path.ingress().credit(len)
            {
                let received = input
                    .egress
                    .activity
                    .amplification_received
                    .checked_add(credit.bytes() as u64);
                let outer_received = input
                    .egress
                    .activity
                    .outer_amplification_received
                    .checked_add(credit.outer_bytes() as u64);
                if let (Some(received), Some(outer_received)) = (received, outer_received) {
                    input.egress.activity.amplification_received = received;
                    input.egress.activity.outer_amplification_received = outer_received;
                }
                input.mark(conn::Effects::TRANSMIT);
            }
            if first & packet::FIXED_BIT == 0 {
                Self::reset_tail(input, &mut token);
                break 'receive Ok(());
            }
            let accept =
                matches!(input.peer.local, Initiator::Client) || long::is_initial_size(len);
            if let Some(initial) = packet.initial() {
                token = None;
                let initial = match initial {
                    Ok(initial) => initial,
                    Err(error) => break 'receive Err(conn::Error::Long(error)),
                };
                if let Err(error) = policy.try_process(
                    input,
                    work,
                    route,
                    bodies::Packet::long(initial, now),
                    sink,
                    identity,
                    from,
                    wire_len,
                ) {
                    break 'receive Err(error);
                }
            }
            let mut packet = packet.into_inner();
            let mut failure = None;
            while let Some(&first) = packet.as_ref().first() {
                if matches!(
                    input.egress.lifecycle.state,
                    conn::State::Draining | conn::State::Closed
                ) {
                    break;
                }
                let closing = input.is_closing();
                if first & 0x80 == 0 {
                    if first & 0x40 == 0 {
                        break;
                    }
                    let pto = match input.try_pto() {
                        Ok((_, pto)) => pto,
                        Err(error) => {
                            break 'receive Self::fail_packet(input, &mut token, error.into());
                        }
                    };
                    let cid = input.path.local.id();
                    let width = cid.as_ref_id().length();
                    let next = conn::Epoch::Application
                        .bind(&input.receive.packet_numbers.spaces)
                        .expected_pn();
                    let Some(key) = input.handshake.keys.read() else {
                        break;
                    };
                    let sealed = match short::Protected::parse(packet, width) {
                        Ok(sealed) => sealed,
                        Err(fail) => {
                            let (_, error) = fail.into_parts();
                            break 'receive Self::fail_packet(
                                input,
                                &mut token,
                                conn::Error::Short(error),
                            );
                        }
                    };
                    let opened = match key.open(sealed, next, now, pto, !closing) {
                        Ok(opened) => opened,
                        Err(fail) => {
                            let (_, error) = fail.into_parts();
                            break 'receive Self::fail_packet(input, &mut token, error);
                        }
                    };
                    if !closing {
                        input.handshake.keys.drop_early();
                    }
                    token = None;
                    if let Err(error) = policy.try_process(
                        input,
                        work,
                        route,
                        bodies::Packet::one_rtt(opened, now, pto),
                        sink,
                        identity,
                        from,
                        wire_len,
                    ) {
                        break 'receive Err(error);
                    }
                    break;
                }
                if first & 0x30 == 0x30 {
                    let (result, authenticated) = if closing {
                        (Ok(()), false)
                    } else {
                        input.receive_retry(packet.as_ref(), now)
                    };
                    if authenticated {
                        token = None;
                    }
                    break 'receive match Self::reset_tail(input, &mut token) {
                        machine::Reset::Accept => Ok(()),
                        machine::Reset::Ignore => result.and_then(|()| failure.map_or(Ok(()), Err)),
                    };
                }
                let long = match (&mut packet).first() {
                    Ok(long) => long,
                    Err(error) => {
                        break 'receive Self::fail_packet(
                            input,
                            &mut token,
                            conn::Error::Long(error),
                        );
                    }
                };
                if (matches!(input.peer.local, Initiator::Client)
                    || matches!(&long, long::Parsed::Initial(_)))
                    && input
                        .path
                        .origin
                        .peer_first_scid
                        .as_ref()
                        .is_some_and(|peer| peer.as_ref_id() != long.scid_ref())
                {
                    continue;
                }
                match long {
                    long::Parsed::Initial(long) if accept => {
                        if let Some(key) = input.handshake.keys.initial() {
                            let peer = (!closing
                                && matches!(input.peer.local, Initiator::Client)
                                && input.path.origin.peer_first_scid.is_none())
                            .then(|| long.scid());
                            let next = conn::Epoch::Initial
                                .bind(&input.receive.packet_numbers.spaces)
                                .expected_pn();
                            let open = match key.decrypt(long, next) {
                                Ok(open) => open,
                                Err(
                                    error @ conn::Error::Crypto(
                                        crypto::Error::Decrypt(_)
                                        | crypto::Error::Sample { .. }
                                        | crypto::Error::Number { .. },
                                    ),
                                ) => {
                                    failure.get_or_insert(error);
                                    continue;
                                }
                                Err(error) => {
                                    break 'receive Self::fail_packet(input, &mut token, error);
                                }
                            };
                            token = None;
                            if let Some(cid) = peer {
                                if let Err(error) = input.path.set_peer(cid) {
                                    break 'receive Err(error);
                                }
                                input.mark(conn::Effects::TRANSMIT);
                            }
                            if let Err(error) = policy.try_process(
                                input,
                                work,
                                route,
                                bodies::Packet::long(open, now),
                                sink,
                                identity,
                                from,
                                wire_len,
                            ) {
                                break 'receive Err(error);
                            }
                        }
                    }
                    long::Parsed::Initial(_) => {}
                    long::Parsed::ZeroRtt(long) => {
                        if let Some(key) = input.handshake.keys.early() {
                            let next = conn::Epoch::Application
                                .bind(&input.receive.packet_numbers.spaces)
                                .expected_pn();
                            let open = match key.decrypt(long, next) {
                                Ok(open) => open,
                                Err(
                                    error @ conn::Error::Crypto(
                                        crypto::Error::Decrypt(_)
                                        | crypto::Error::Sample { .. }
                                        | crypto::Error::Number { .. },
                                    ),
                                ) => {
                                    failure.get_or_insert(error);
                                    continue;
                                }
                                Err(error) => {
                                    break 'receive Self::fail_packet(input, &mut token, error);
                                }
                            };
                            token = None;
                            if let Err(error) = policy.try_process(
                                input,
                                work,
                                route,
                                bodies::Packet::long(open, now),
                                sink,
                                identity,
                                from,
                                wire_len,
                            ) {
                                break 'receive Err(error);
                            }
                        }
                    }
                    long::Parsed::Handshake(long) => {
                        if let Some(key) = input.handshake.keys.handshake() {
                            let next = conn::Epoch::Handshake
                                .bind(&input.receive.packet_numbers.spaces)
                                .expected_pn();
                            let open = match key.decrypt(long, next) {
                                Ok(open) => open,
                                Err(
                                    error @ conn::Error::Crypto(
                                        crypto::Error::Decrypt(_)
                                        | crypto::Error::Sample { .. }
                                        | crypto::Error::Number { .. },
                                    ),
                                ) => {
                                    failure.get_or_insert(error);
                                    continue;
                                }
                                Err(error) => {
                                    break 'receive Self::fail_packet(input, &mut token, error);
                                }
                            };
                            token = None;
                            if !closing && !input.egress.activity.peer_address_validated {
                                input.egress.activity.peer_address_validated = true;
                                input.mark(conn::Effects::TRANSMIT);
                            }
                            if let Err(error) = policy.try_process(
                                input,
                                work,
                                route,
                                bodies::Packet::long(open, now),
                                sink,
                                identity,
                                from,
                                wire_len,
                            ) {
                                break 'receive Err(error);
                            }
                        }
                    }
                }
            }
            match Self::reset_tail(input, &mut token) {
                machine::Reset::Accept => Ok(()),
                machine::Reset::Ignore => failure.map_or(Ok(()), Err),
            }
        };
        (result, token)
    }

    fn reset_tail(input: &mut Self, token: &mut Option<reset::Token>) -> machine::Reset {
        let Some(candidate) = *token else {
            return machine::Reset::Ignore;
        };
        let outcome = input.reset(None, candidate);
        if matches!(outcome, machine::Reset::Accept) {
            *token = None;
            input.mark(conn::Effects::LIFECYCLE);
        }
        outcome
    }

    /// Authenticated protocol failures retain their exact error, not the reset tail.
    fn fail_packet(
        input: &mut Self,
        token: &mut Option<reset::Token>,
        error: conn::Error,
    ) -> Result<(), conn::Error> {
        if !matches!(
            error,
            conn::Error::Short(_)
                | conn::Error::Long(_)
                | conn::Error::AeadLimitReached
                | conn::Error::Crypto(
                    crypto::Error::Decrypt(_)
                        | crypto::Error::HeaderDecrypt(_)
                        | crypto::Error::Sample { .. }
                        | crypto::Error::Number { .. }
                )
        ) {
            *token = None;
            return input.reject_packet(error);
        }
        match Self::reset_tail(input, token) {
            machine::Reset::Accept => Ok(()),
            machine::Reset::Ignore => input.reject_packet(error),
        }
    }
}
