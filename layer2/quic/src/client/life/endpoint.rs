use std::mem::MaybeUninit;

use o3::depot::{self, queue::links};

use crate::client::{self, life::due::Due};
use crate::conn::{id, life};

#[derive(Clone, Copy)]
pub(super) enum Live {
    Handshaking,
    Data,
    Active,
}

#[derive(Clone, Copy)]
pub(super) enum Phase {
    Scheduled,
    Dormant,
    Control,
    Live(Live),
}

#[derive(Clone, Copy)]
pub(super) union Payload<'d, const DOMAIN: u8> {
    pub(super) handle: id::Handle<id::Driver<'d>, DOMAIN>,
    pub(super) attempt: client::AttemptId,
}

pub(super) struct Endpoint<'d, const DOMAIN: u8> {
    pub(super) attempt: client::AttemptState,
    pub(super) reconnect: Option<life::Reconnect>,
    pub(super) hook: links::Hook,
    pub(super) phase: Phase,
    pub(super) payload: MaybeUninit<Payload<'d, DOMAIN>>,
}

impl<'d, const DOMAIN: u8> Endpoint<'d, DOMAIN> {
    pub(super) fn scheduled(rows: &[Self], due: &Due) -> Option<links::Index> {
        let offset = due.slot.index() as usize;
        let endpoint = rows.get(offset)?;
        if !matches!(endpoint.phase, Phase::Scheduled) || endpoint.attempt != due.attempt {
            return None;
        }
        // SAFETY: this initialized endpoint belongs to the admitted resident plane.
        Some(unsafe { <links::Index as depot::raw::Word>::from_offset(offset) })
    }

    pub(super) fn live(&self) -> Option<(Live, id::Handle<id::Driver<'d>, DOMAIN>)> {
        let Phase::Live(phase) = self.phase else {
            return None;
        };
        // SAFETY: bind_due installs the handle before publishing a live phase.
        Some((phase, unsafe { self.payload.assume_init_ref().handle }))
    }

    pub(super) fn handle(&self) -> Option<id::Handle<id::Driver<'d>, DOMAIN>> {
        self.live().map(|(_, handle)| handle)
    }
}
