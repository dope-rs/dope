use crate::client::{
    self,
    life::{Attempt, Table},
};
use crate::conn::{id, life};
use crate::runtime::mux;
use o3::depot::{heap::keyed, queue::links};
use std::time;

type Selected<'a, T> = keyed::Selected<'a, time::Instant, T, { mux::MAX_CONNECTIONS }, u32>;

#[derive(Clone, Copy)]
pub(super) enum Live {
    Handshaking,
    Data,
    Active,
}

pub(super) enum Phase<'d, const DOMAIN: u8> {
    Scheduled,
    Dormant,
    Control(client::AttemptId),
    Live(Live, id::Handle<id::Driver<'d>, DOMAIN>),
}

pub(in crate::client) struct Endpoint<'d, const DOMAIN: u8> {
    pub(in crate::client) attempt: client::AttemptState,
    pub(super) reconnect: Option<life::Reconnect>,
    pub(super) phase: Phase<'d, DOMAIN>,
}

impl<const DOMAIN: u8> From<links::Index> for Endpoint<'_, DOMAIN> {
    fn from(_: links::Index) -> Self {
        Self {
            attempt: client::AttemptState::initial(),
            reconnect: None,
            phase: Phase::Scheduled,
        }
    }
}

impl<'d, const DOMAIN: u8> Endpoint<'d, DOMAIN> {
    pub(super) fn is_due(&self, due: &Attempt) -> bool {
        matches!(self.phase, Phase::Scheduled) && self.attempt == due.attempt
    }

    pub(super) fn reservation<'a>(
        table: &'a mut Table<'d, DOMAIN>,
        due: &Attempt,
    ) -> Option<Selected<'a, Self>> {
        let mut selected = table.rows.occupied(due.index)?;
        selected.resident().is_due(due).then_some(selected)
    }

    fn live(&self) -> Option<(Live, id::Handle<id::Driver<'d>, DOMAIN>)> {
        let Phase::Live(phase, handle) = self.phase else {
            return None;
        };
        Some((phase, handle))
    }

    pub(super) fn phase(&self, handle: id::Handle<id::Driver<'d>, DOMAIN>) -> Option<Live> {
        let (phase, current) = self.live()?;
        (current == handle).then_some(phase)
    }

    pub(in crate::client) fn handle(&self) -> Option<id::Handle<id::Driver<'d>, DOMAIN>> {
        Some(self.live()?.1)
    }
}
