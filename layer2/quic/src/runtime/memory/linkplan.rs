use crate::runtime::mux::output;
use dope::core::driver::settings::{self, claim, errors::Claim};
use o3::{
    alloc,
    buffer::{resident, storage::provided},
};
use std::{net, num};

#[derive(Clone, Copy)]
pub(super) struct Limits {
    pub(super) entries: num::NonZero<u32>,
    pub(super) flight: num::NonZero<u32>,
}

#[derive(Clone, Copy)]
pub struct LinkPlan<const FROM: u8, const TO: u8> {
    pub(super) limits: Limits,
    pub(super) local: net::SocketAddr,
    pub(super) peer: net::SocketAddr,
}

impl<const FROM: u8, const TO: u8> LinkPlan<FROM, TO> {
    pub fn try_arena(self) -> Result<provided::raw::Arena<output::Flight, Self>, alloc::Error> {
        Ok(provided::raw::Arena::try_allocate(self.limits.entries)?.initialize(self))
    }
}

impl<const FROM: u8, const TO: u8> settings::Resource for LinkPlan<FROM, TO> {
    type Domains = resident::Domain;

    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, Claim> {
        needs.include(claim::Claim::new(settings::Routes::EMPTY))
    }
}
