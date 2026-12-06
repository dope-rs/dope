use crate::client::{
    self,
    life::{Attempt, Table},
};
use crate::conn::{id, life};
use o3::depot::queue::links;
use std::mem::MaybeUninit;

#[derive(Clone, Copy)]
pub(super) enum Live {
    Handshaking,
    Data,
    Active,
}

pub(super) enum Phase {
    Scheduled,
    Dormant,
    Control,
    Live(Live),
}

pub(super) union Payload<'d, const DOMAIN: u8> {
    pub(super) handle: id::Handle<id::Driver<'d>, DOMAIN>,
    pub(super) attempt: client::AttemptId,
}

pub(in crate::client) struct Endpoint<'d, const DOMAIN: u8> {
    pub(in crate::client) attempt: client::AttemptState,
    pub(super) reconnect: Option<life::Reconnect>,
    pub(super) hook: links::Hook,
    pub(super) phase: Phase,
    pub(super) payload: MaybeUninit<Payload<'d, DOMAIN>>,
}

impl<'d, const DOMAIN: u8> Endpoint<'d, DOMAIN> {
    pub(super) fn is_due(&self, due: &Attempt) -> bool {
        matches!(self.phase, Phase::Scheduled) && self.attempt == due.attempt
    }

    pub(super) fn reservation<'a>(
        table: &'a mut Table<'d, DOMAIN>,
        due: &Attempt,
    ) -> Option<(usize, &'a mut Self)> {
        let position = *table.rows.tail().get(due.index.get())?;
        // SAFETY: the reverse and resident planes have the same admitted length.
        let row = unsafe { table.rows.resident_mut(due.index) };
        row.is_due(due).then_some((position as usize, row))
    }

    fn live(&self) -> Option<(Live, id::Handle<id::Driver<'d>, DOMAIN>)> {
        let Phase::Live(phase) = self.phase else {
            return None;
        };
        // SAFETY: bind_due initializes the handle before publishing every live phase.
        Some((phase, unsafe { self.payload.assume_init_ref().handle }))
    }

    pub(super) fn phase(&self, handle: id::Handle<id::Driver<'d>, DOMAIN>) -> Option<Live> {
        let (phase, current) = self.live()?;
        (current == handle).then_some(phase)
    }

    pub(in crate::client) fn handle(&self) -> Option<id::Handle<id::Driver<'d>, DOMAIN>> {
        Some(self.live()?.1)
    }
}
