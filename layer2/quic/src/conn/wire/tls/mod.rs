use std::time;

use o3::alloc;
use rustls::{Error, HandshakeKind, pki_types::CertificateDer, quic};

use crate::conn::life::options::capacity;
use crate::conn::life::tls::clients;
use crate::conn::wire::crypto::tx;
use crate::conn::wire::ingress::events;
use crate::conn::{self, stream::state, wire};
use crate::proto::param;
use crate::security::{crypto, qkdf};
use crate::stream::Recv;
use crate::wire::{packet::kind, stream::Initiator};
use crypto::op;
use qkdf::origin;

pub(in crate::conn) mod ciphers;
mod finish;
mod keys;
pub(in crate::conn) mod packets;
pub mod peers;
mod progress;
use progress::{Early, Progress, State};

/// Maximum retained CRYPTO output in one packet-number space.
pub(in crate::conn) const MAX_CRYPTO_BYTES: usize = 64 * 1024;

pub struct Handshake<const DOMAIN: u8, A = Option<clients::Authority>> {
    tls: quic::Connection,
    progress: Progress,
    pub(in crate::conn) keys: ciphers::State,
    pub(in crate::conn) crypto: tx::Tx,
    pub peer: peers::State<A>,
}

#[derive(Default)]
struct Change {
    done: bool,
    reject_early: bool,
    keys_changed: bool,
}

impl<const DOMAIN: u8> Handshake<DOMAIN, ()> {
    pub(in crate::conn) fn bind_auth(self, auth: clients::Authority) -> Handshake<DOMAIN> {
        Handshake {
            tls: self.tls,
            progress: self.progress,
            keys: self.keys,
            crypto: self.crypto,
            peer: self.peer.bind_auth(auth),
        }
    }
}

impl<const DOMAIN: u8, A> Handshake<DOMAIN, A> {
    pub fn certs(&self) -> Option<&[CertificateDer<'_>]> {
        (!self.tls.is_handshaking())
            .then(|| self.tls.peer_certificates())
            .flatten()
    }

    pub(in crate::conn) fn try_new(
        tls: quic::Connection,
        rx: crypto::Key<kind::Initial, origin::Peer, op::Open>,
        tx: crypto::Key<kind::Initial, origin::Local, op::Seal>,
        cap: capacity::Capacity<capacity::Crypto>,
        auth: A,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            tls,
            progress: Progress::new(),
            keys: ciphers::State::new(rx, tx),
            crypto: tx::Tx::try_new(cap)?,
            peer: peers::State::new(auth),
        })
    }

    pub(in crate::conn) fn try_start(&mut self) -> Result<(), conn::Error> {
        self.advance().map(|_| ())
    }

    pub(in crate::conn) fn early_params(&self) -> Option<Result<&[u8], conn::Error>> {
        if !matches!(self.progress.early, Early::Offered) {
            return None;
        }
        Some(self.params())
    }

    fn params(&self) -> Result<&[u8], conn::Error> {
        self.tls
            .quic_transport_parameters()
            .ok_or(conn::Error::TransportParameterMismatch)
    }

    fn advance(&mut self) -> Result<Change, conn::Error> {
        match self.progress.state {
            State::Handshaking => {}
            State::Complete => return Ok(Change::default()),
            State::Failed => return Err(conn::Error::ProtocolViolation),
        }
        let result = self.drain();
        if result.is_err() {
            self.progress.state = State::Failed;
        }
        result
    }

    /// Commits each flight before publishing its next keys; failure is terminal.
    fn drain(&mut self) -> Result<Change, conn::Error> {
        let mut outcome = Change::default();
        if matches!(
            self.tls.handshake_kind(),
            Some(HandshakeKind::FullWithHelloRetryRequest)
        ) {
            outcome.reject_early = matches!(self.progress.early, Early::Offered)
                && matches!(self.tls, quic::Connection::Client(_));
            self.progress.early = Early::Rejected;
            self.keys.drop_early();
        }
        if matches!(self.progress.early, Early::Unavailable)
            && self.progress.write == conn::Epoch::Initial
            && let Some(keys) = self.tls.zero_rtt_keys()
        {
            match self.tls {
                quic::Connection::Client(_) => {
                    let key = crypto::Key::try_new(keys)?;
                    self.keys.long.zero_rtt_write = Some(ciphers::LongWrite::new(key));
                }
                quic::Connection::Server(_) => {
                    self.keys.try_admit(keys.packet.integrity_limit())?;
                    self.keys.long.zero_rtt_read = Some(crypto::Key::try_new(keys)?);
                }
            }
            self.progress.early = Early::Offered;
        }
        loop {
            let change = self
                .crypto
                .bytes
                .try_write(self.progress.write, &mut self.tls)
                .map_err(conn::Error::Tls)?;
            match change {
                Some(quic::KeyChange::Handshake { keys }) => {
                    self.keys.try_admit(keys.remote.packet.integrity_limit())?;
                    let read = crypto::Key::try_new(keys.remote)?;
                    let write = crypto::Key::try_new(keys.local)?;
                    self.keys.long.handshake_read = Some(read);
                    self.keys.long.handshake_write = Some(ciphers::LongWrite::new(write));
                    self.progress.read = conn::Epoch::Handshake;
                    self.progress.write = conn::Epoch::Handshake;
                }
                Some(quic::KeyChange::OneRtt { keys, next }) => {
                    self.keys.try_install(keys, next)?;
                    self.keys.long.zero_rtt_write = None;
                    self.progress.write = conn::Epoch::Application;
                }
                None => break,
            }
            outcome.keys_changed = true;
        }
        if matches!(self.progress.state, State::Handshaking) && !self.tls.is_handshaking() {
            let accepted = match &self.tls {
                quic::Connection::Client(tls) => tls.is_early_data_accepted(),
                quic::Connection::Server(_) => matches!(self.progress.early, Early::Offered),
            };
            if accepted {
                self.peer.accept_early();
            } else if matches!(self.progress.early, Early::Offered) {
                self.keys.long.zero_rtt_write = None;
                self.progress.early = Early::Rejected;
                outcome.reject_early = true;
            }
            self.progress.state = State::Complete;
            self.progress.read = conn::Epoch::Application;
            outcome.done = true;
        }
        Ok(outcome)
    }

    pub(in crate::conn) fn discard(&mut self, epoch: conn::Epoch) {
        self.keys.discard(epoch);
        self.crypto.discard(epoch);
    }
}

impl<const DOMAIN: u8> conn::Protocol<DOMAIN> {
    pub(in crate::conn::wire) fn read_crypto<'d, B, J, F, E, const TRACKED: usize>(
        &mut self,
        meta: &wire::ingress::frames::PacketMeta,
        data: &[u8],
        streams: &mut state::State<'d, B>,
        peer: &mut conn::PeerState<TRACKED>,
        observer: &mut events::Datagram<'_, J, F, E>,
    ) -> Result<(), conn::Error>
    where
        B: Recv,
        J: Copy,
        F: Copy,
        E: events::Sink<J, F>,
    {
        let epoch = meta.epoch();
        let now = meta.now;
        let Self {
            egress,
            control: ctrl,
            handshake: session,
            path,
        } = self;
        let local = peer.local;
        let params = &mut peer.transport_params;
        if matches!(session.progress.state, State::Failed) {
            return Err(conn::Error::ProtocolViolation);
        }
        if epoch != session.progress.read {
            session.progress.state = State::Failed;
            return Err(conn::Error::Tls(wire::Tls::Epoch(epoch)));
        }
        if let Err(error) = session.tls.read_hs(data) {
            session.progress.state = State::Failed;
            if matches!(
                error,
                Error::InvalidCertificate(_)
                    | Error::InvalidCertRevocationList(_)
                    | Error::NoCertificatesPresented
                    | Error::UnsupportedNameType
            ) {
                observer.certificate(&error);
            }
            return Err(conn::Error::Handshake(wire::Handshake {
                error,
                alert: session.tls.alert(),
            }));
        }
        let change = session.advance()?;
        if change.reject_early {
            peer.reconcile.insert(conn::Effects::EARLY_DATA_REJECTED);
            peer.reconcile.project(conn::DeadlineMode::Exact);
            if conn::Epoch::Application
                .bind(&egress.recovery.spaces)
                .largest_acked
                .is_some()
            {
                return Err(conn::Error::ProtocolViolation);
            }
            egress
                .recovery
                .packet_journals
                .requeue::<true, DOMAIN, B>(ctrl, session, streams);
            streams.transmit.reject_early(ctrl)?;
            egress.try_update(&session.keys, streams.local(), now)?;
        }
        if change.done {
            let keys = session.keys.try_pending()?;
            let encoded = session.tls.quic_transport_parameters();
            let early = session.peer.is_early();
            let remote =
                param::Codec::decode(encoded.ok_or(conn::Error::TransportParameterMismatch)?)?;
            finish::try_check_peer(&remote, path, params.as_ref(), local, early)?;
            let id = remote.identity();
            let flow = remote.flow();
            let timing = remote.timing();
            keys.activate();
            if matches!(local, Initiator::Client)
                && let Some(token) = id.reset()
            {
                path.peer.set_token(token);
            }
            let mut counts = [flow.bidi_count(), flow.uni_count()];
            let transmit = &mut streams.transmit;
            if early {
                for (count, previous) in counts.iter_mut().zip(streams.local_initiated.peer_max) {
                    *count = (*count).max(previous);
                }
                transmit.peer.data_credit.raise(flow.initial_data(), ctrl);
            } else {
                transmit.peer.data_credit.replace(flow.initial_data(), ctrl);
            }
            transmit.set_credit(&remote, local, early, ctrl);
            streams.local_initiated.peer_max = counts;
            egress
                .cc
                .set_peer_max(flow.udp_max())
                .ok_or(conn::Error::TransportParameterMismatch)?;
            egress.recovery.peer_max_ack_delay =
                time::Duration::from_millis(u64::from(timing.ack_ms()));
            path.local.issue(id.cid_limit(), &mut egress.derived);
            *params = Some(remote);
            egress.lifecycle.state = conn::State::Established;
            egress.lifecycle.deadline = None;
            if matches!(local, Initiator::Server) {
                egress.lifecycle.handshake_confirmed = true;
            }
            egress.derived.establish(local);
        }
        if change.keys_changed {
            peer.reconcile.project(conn::DeadlineMode::Exact);
            egress.try_update(&session.keys, local, now)?;
        }
        Ok(())
    }
}
