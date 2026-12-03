use std::{mem, time};

use crate::{
    conn,
    security::qkdf,
    stream,
    wire::{packet::long::retry, stream::Initiator},
};
use conn::output::{recovery::epochs, transmit};
use transmit::builder;

impl<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>
    conn::Machine<'d, DOMAIN, B, TRACKED>
{
    pub(super) fn receive_retry(
        &mut self,
        wire: &[u8],
        now: time::Instant,
    ) -> (Result<(), conn::Error>, bool) {
        let mut authenticated = false;
        let result = 'retry: {
            let input = self;
            if !matches!(input.peer.local, Initiator::Client) || input.control.probe.is_retry() {
                break 'retry Ok(());
            }
            if !input.handshake.keys.long.can_retry() || input.path.origin.peer_first_scid.is_some()
            {
                break 'retry Ok(());
            }
            let retry = match retry::Ref::decode(wire) {
                Ok(retry) => retry,
                Err(error) => break 'retry Err(conn::Error::Long(error)),
            };
            let odcid = input.path.origin.original_dcid;
            let local = input.path.local.id();
            let buf = &mut input.scratch.header;
            let (peer, size) = {
                let check = match retry.verify_into(odcid.as_ref_id(), local.as_ref_id(), buf) {
                    Ok(check) => check,
                    Err(error) => {
                        buf.clear();
                        break 'retry Err(conn::Error::Retry(error));
                    }
                };
                let Some(valid) = check else {
                    break 'retry Ok(());
                };
                authenticated = true;
                let peer = valid.scid().into_owned();
                let size = valid.token().len();
                if let Err(error) = input.path.peer.validate_id(peer.as_ref_id()) {
                    buf.clear();
                    break 'retry Err(error);
                }
                (peer, size)
            };
            *buf = input.path.origin.retry(mem::take(buf));
            let pmtu = input.egress.cc.metrics().current_mtu() as usize;
            let limit = input.egress.cc.metrics().ceiling().min(pmtu);
            let Some(number) = conn::Epoch::Initial
                .bind_mut(&mut input.egress.recovery.spaces)
                .next()
            else {
                input.close_now();
                input.mark(conn::Effects::LIFECYCLE);
                break 'retry Ok(());
            };
            let plain =
                builder::initial_for(peer.len(), local.len(), size, limit, number.encoded_len());
            let crypto = input.handshake.crypto.bytes(conn::Epoch::Initial).len();
            if limit < conn::MIN_INITIAL_LEN || crypto == 0 || plain <= 3 {
                input.close_now();
                input.mark(conn::Effects::LIFECYCLE);
                break 'retry Err(conn::Error::PacketCeiling);
            }
            let secret = match qkdf::Initial::try_new(peer.as_slice()) {
                Ok(secret) => secret,
                Err(error) => break 'retry Err(error.into()),
            };
            epochs::drain(&mut input.egress, &input.handshake, conn::Epoch::Initial);
            input.handshake.crypto.retry();
            let space = conn::Epoch::Initial.bind_mut(&mut input.egress.recovery.spaces);
            space.largest_acked = None;
            space.time_of_last_ack_eliciting = None;
            input.receive.packet_numbers.discard(conn::Epoch::Initial);
            input.receive.crypto.discard(conn::Epoch::Initial);
            let keys = match qkdf::Pair::try_client(secret) {
                Ok(keys) => keys,
                Err(error) => break 'retry Err(error.into()),
            };
            input.handshake.keys.long.replace(keys.peer, keys.local);
            input.path.origin.retry_source_cid = Some(peer);
            if let Err(error) = input.path.peer.set_id(peer) {
                break 'retry Err(error);
            };
            input.control.probe.record_retry();
            input.egress.lifecycle.sent_initial = false;
            input.mark(conn::Effects::SCHEDULER);
            match input
                .egress
                .try_update(&input.handshake.keys, input.peer.local, now)
            {
                Ok(()) => Ok(()),
                Err(error) => Err(input.fail_timing(error).into()),
            }
        };
        (result, authenticated)
    }
}

const _: () = assert!(usize::BITS >= u64::BITS);
