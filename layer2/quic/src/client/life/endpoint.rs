use std::mem::MaybeUninit;

use o3::depot::queue::links;

use crate::client;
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
