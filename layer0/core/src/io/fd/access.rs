use std::mem;

use dope_sys::io::reactor::event::kind::Socket;
use o3::{depot::arena::slab::Vacancy, mem::Lease};

use crate::{
    driver::{
        self,
        route::{self, indices},
    },
    io::{
        event::net::{accept, socket},
        fd::{
            domain,
            domain::{Outbound, retire},
            handles, identity, lease, states,
        },
    },
};

#[derive(Clone, Copy)]
#[repr(transparent)]
pub(crate) struct Access<'d>(driver::Reference<'d>);

impl<'d> Access<'d> {
    pub(crate) const fn new(driver: driver::Reference<'d>) -> Self {
        Self(driver)
    }

    pub(crate) fn acquire(
        self,
        key: route::Id,
        local: indices::SlotIndex,
    ) -> Result<handles::SocketSlot<'d>, Vacancy> {
        let id = domain::Outbound::from(self.domain()).acquire(key, local)?;
        Ok(handles::SocketSlot::from_claim(id, self.0))
    }

    pub(crate) fn retire(self, id: identity::Identity<'d>) {
        let arena = self.0.ready().arena();
        arena.descriptors().retire().retire(id);
        arena.unqueue_fd(&id);
    }

    pub(crate) fn unopened(self, id: identity::Identity<'d, handles::OutboundSlot>) {
        let arena = self.0.ready().arena();
        arena.descriptors().retire().unopened(id);
        arena.unqueue_fd(&id);
    }

    pub(crate) fn creating(self, id: identity::Identity<'d, handles::OutboundSlot>) {
        let arena = self.0.ready().arena();
        arena.descriptors().retire().creating(id);
        arena.unqueue_fd(&id);
    }

    pub(crate) fn set_target(self, id: identity::Identity<'d>, target: route::Token) {
        self.0.ready().arena().descriptors().set_target(id, target);
    }

    pub(crate) fn discard(self, slot: handles::OutboundSlot) {
        self.0.ready().arena().unqueue_fd(&slot);
        self.domain().retire().discard(slot);
    }

    pub(crate) fn domain(self) -> &'d domain::Domain {
        self.0.ready().arena().descriptors()
    }

    pub(crate) fn creation(&self, target: route::Erased<'d, Socket>) -> Option<domain::Creation> {
        let key = target.route().app()?;
        domain::Outbound::from(self.domain()).creation(key, target.slot())
    }

    pub(crate) fn fail_create(&self, creation: domain::Creation) {
        let domain = self.domain();
        let slot = *creation.as_ref();
        let owner = slot.owner();
        let state = domain.resident.lifecycle(slot.into());
        if state.get().phase() == states::Phase::CREATING_ONE {
            state.set(states::SlotState::route(states::Phase::FAILED_ONE, owner));
        } else {
            Outbound::from(domain).release_slot(slot);
        }
    }

    pub(crate) fn created(
        &self,
        creation: domain::Creation,
    ) -> Result<handles::CreatedSlot<'d>, socket::Failure> {
        let slot = *creation.as_ref();
        match domain::Outbound::from(self.domain()).created(creation) {
            domain::Create::Deliver => Ok(handles::CreatedSlot {
                inner: Lease::open(handles::Discard { driver: self.0 }, slot),
            }),
            domain::Create::Retired => Err(socket::Failure::Retired),
        }
    }

    pub(crate) fn accepted(
        &self,
        accepted: handles::Accepted,
    ) -> Result<handles::Descriptor<'d>, accept::Failure> {
        let slot = accepted.physical();
        let Some(id) = self.domain().claim(slot) else {
            return Err(self.abandon(accepted).into());
        };
        Ok(handles::Descriptor {
            lease: lease::Lease::<lease::Active>::from_claim(id, self.0),
        })
    }

    pub(crate) fn abandon(&self, accepted: handles::Accepted) -> handles::Reclaimed {
        self.0.ready().arena().unqueue_fd(&accepted);
        self.domain().retire().abandon(accepted)
    }

    pub(crate) fn reclaim(&self, creation: domain::Creation) {
        let slot = *creation.as_ref();
        if matches!(
            domain::Outbound::from(self.domain()).created(creation),
            domain::Create::Deliver,
        ) {
            self.discard(slot);
        }
    }

    pub(crate) fn retirement(&self) -> retire::View<'d> {
        self.domain().retire()
    }
}

impl<'d> AsRef<driver::Reference<'d>> for Access<'d> {
    fn as_ref(&self) -> &driver::Reference<'d> {
        &self.0
    }
}

const _: () = {
    assert!(mem::size_of::<Access<'_>>() == mem::size_of::<driver::Reference<'_>>());
    assert!(mem::align_of::<Access<'_>>() == mem::align_of::<driver::Reference<'_>>());
    assert!(mem::size_of::<domain::Create>() == mem::size_of::<u8>());
    assert!(mem::align_of::<domain::Create>() == mem::align_of::<u8>());
};
