use crate::conn::output::control;
use o3::alloc::VecExt as _;
use std::collections;

use crate::{
    conn, errors, proto, proto::recovery::numbers, proto::recovery::pmtud, runtime::routing,
    security::secrets, stream,
};
use conn::stream::Streams;
use conn::{life::options, output, wire};
use proto::param::Set;
use wire::ingress::frames::record;
use wire::{
    path::{self, setup},
    tls,
};

pub(super) struct Assembly<'a, const DOMAIN: u8> {
    pub(super) input: &'a options::Options,
    pub(super) wire: tls::Handshake<DOMAIN>,
    pub(super) identities: setup::Identities,
    pub(super) tokens: setup::Tokens,
    pub(super) shard: Option<routing::Shard>,
    pub(super) valid: bool,
}

impl<const DOMAIN: u8> Assembly<'_, DOMAIN> {
    pub(super) fn try_finish<'d, B, const TRACKED: usize>(
        self,
        reset: Option<secrets::Reset>,
        peer: &mut Option<Set>,
    ) -> Result<conn::Machine<'d, DOMAIN, B, TRACKED>, errors::Connect>
    where
        B: stream::Recv,
    {
        let Self {
            input,
            wire,
            identities: ids,
            tokens,
            shard,
            valid,
        } = self;
        let options::Options {
            transport: cfg,
            datagrams: dgram,
            streams: opts,
            journals: logs,
            security: _,
        } = input;
        let tp = cfg.params();
        let timer = tp.timing();
        let flow = cfg.flow();
        let pkt = logs.packet;
        let ctrl = logs.control;
        let strm = logs.stream;
        let side = tokens.initiator();
        let route = path::State::new(setup::Setup {
            identities: ids,
            tokens,
            peer_shard: shard,
            stateless_reset_secret: reset,
            options: cfg.identity(),
        });
        let egress = output::Egress::new(output::Setup {
            packet_journal_capacity: pkt,
            control_journal_capacity: ctrl,
            stream_journal_capacity: strm,
            max_pmtu: cfg.max_pmtu(),
            pending_datagrams_capacity: dgram.pending(),
            peer_address_validated: valid,
        });
        let stream = Streams::try_new(side, strm, flow, *opts).map_err(errors::Connect::Stream)?;
        let mut conn = conn::Machine {
            protocol: conn::Protocol {
                egress,
                control: control::State::new(ctrl),
                handshake: wire,
                path: route,
            },
            streams: stream,
            receive: conn::ReceiveState {
                packet_numbers: numbers::Spaces::new(timer.ack_ms(), timer.ack_exponent()),
                crypto: record::Spaces::new(),
                datagrams: collections::VecDeque::new(),
                datagram_capacity: dgram.incoming(),
                local_max_datagram_frame_size: flow.datagram(),
            },
            scratch: conn::Scratch {
                frames: Vec::try_new(pmtud::BASE_PMTU as usize)?,
                header: Vec::try_new(128)?,
            },
            peer: conn::PeerState {
                local: side,
                application_timeout: false,
                reconcile: conn::Effects::<TRACKED>::initial(),
                transport_params: None,
                local_max_idle_ms: timer.idle_ms(),
                application_deadline: None,
            },
        };
        if let Some(peer) = peer.take() {
            let saved = peer.flow();
            let core = &mut conn;
            core.streams
                .transmit
                .peer
                .data_credit
                .raise(saved.initial_data(), &mut core.protocol.control);
            core.streams.local_initiated.peer_max = [saved.bidi_count(), saved.uni_count()];
            core.peer.transport_params = Some(peer);
        }
        Ok(conn)
    }
}
