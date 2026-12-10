use o3::base::cell::region;
use o3::depot::queue::round::set;

use crate::service::{
    discover,
    health::{Failures, Generation, Next},
    pool::{
        MemberKey, Target,
        members::{Occupied, Unlinked, Update},
    },
};

/// Native schedule membership selects the live view of this canonical health value.
pub(super) struct Health {
    pub(super) generation: Generation,
    pub(super) failures: Failures,
    pub(super) phase: Phase,
    /// Desired members retain scheduling hints; retired members have no demand.
    /// Dial admission and retirement check the current source under its region token.
    pub(super) demand: Option<Demand>,
    pub(super) owners: u32,
}

#[derive(Debug)]
pub(in crate::service::pool) struct Exhausted;

impl Health {
    const fn new() -> Self {
        Self {
            generation: Generation::INITIAL,
            failures: Failures::new(),
            phase: Phase::Dial(Ready::Healthy),
            demand: Some(Demand::Both),
            owners: 0,
        }
    }
    pub(super) const fn target(&self, member: MemberKey) -> Target {
        Target {
            member,
            health: self.generation,
        }
    }

    pub(super) fn matches(&self, target: Target) -> bool {
        self.generation == target.health
    }

    pub(super) const fn try_ready(&mut self, ready: Ready) -> Result<(), Exhausted> {
        match self.generation.next() {
            Next::Advanced(epoch) => {
                self.generation = epoch;
                if let Ready::Healthy = ready {
                    self.failures = Failures::new();
                }
                self.phase = Phase::Dial(ready);
                Ok(())
            }
            Next::Exhausted => {
                self.phase = Phase::Exhausted;
                Err(Exhausted)
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::service::pool) enum Demand {
    Absent,
    Eligible,
    Retained,
    Both,
}

impl Demand {
    pub(super) fn current<'d, D: discover::Demand<'d>>(
        source: &D,
        id: &D::Endpoint,
        token: &region::Token<region::Identity<'d, 1>>,
    ) -> Self {
        Self::new(source.is_eligible(id, token), source.is_retained(id, token))
    }

    pub(in crate::service::pool) const fn new(eligible: bool, retained: bool) -> Self {
        match (eligible, retained) {
            (false, false) => Self::Absent,
            (true, false) => Self::Eligible,
            (false, true) => Self::Retained,
            (true, true) => Self::Both,
        }
    }

    pub(in crate::service::pool) const fn is_retained(self) -> bool {
        matches!(self, Self::Retained | Self::Both)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Ready {
    Healthy,
    Probe,
}

/// A dialable probe is available while linked and in flight while unlinked.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Phase {
    Dial(Ready),
    Backoff,
    Exhausted,
}

pub(in crate::service::pool) struct Record<I, A> {
    pub(super) id: I,
    pub(super) addr: A,
    pub(super) health: Health,
}

impl<I, A> Record<I, A> {
    pub(super) fn new(id: I, addr: A) -> Self {
        Self {
            id,
            addr,
            health: Health::new(),
        }
    }

    pub(super) fn is_desired(&self) -> bool {
        self.health.demand.is_some()
    }

    /// Only successful health advancement can consume idle ownership into schedule membership.
    pub(super) fn try_resume<'a>(
        mut entry: Unlinked<'a, I, A>,
        ready: Ready,
    ) -> Result<&'a mut Self, Exhausted> {
        entry.get_mut().health.try_ready(ready)?;
        Ok(entry.insert().into_mut())
    }

    pub(super) fn cancel(entry: Occupied<'_, I, A>, target: Target) -> Update {
        if !entry.get().health.matches(target) {
            return Update::Ignored;
        }
        let set::State::Idle(entry) = entry.state() else {
            return Update::Ignored;
        };
        if entry.get().health.phase != Phase::Dial(Ready::Probe) {
            return Update::Ignored;
        }
        match Self::try_resume(entry, Ready::Probe) {
            Ok(_) => Update::Applied,
            Err(self::Exhausted) => Update::Exhausted,
        }
    }
}

const _: [(); size_of::<Health>()] = [(); size_of::<(Generation, [u8; 4])>()];
const _: [(); size_of::<Ready>()] = [(); 1];
const _: [(); size_of::<Phase>()] = [(); 1];
const _: [(); size_of::<Option<Demand>>()] = [(); size_of::<bool>()];
const _: [(); size_of::<Record<u32, u32>>()] = [(); size_of::<Health>() + size_of::<[u32; 2]>()];
