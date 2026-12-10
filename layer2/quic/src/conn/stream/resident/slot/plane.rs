use std::{mem, ops::ControlFlow};

use o3::depot::queue::indexed::keyed;

use crate::conn::stream::resident::slot;

pub(in crate::conn) trait Policy: Default {
    fn set_active<Side, Value, Auxiliary>(
        &mut self,
        core: &mut Core,
        entry: &mut slot::Occupied<'_, Side, Value, Auxiliary>,
        active: bool,
    );

    fn remove<Side, V, A>(
        &mut self,
        member: keyed::Slot<slot::Activity<'_, '_, Side, V, A>>,
        length: &mut u32,
    );
}

#[derive(Default)]
pub(in crate::conn) struct HeadOnly {
    pub(super) remaining: u32,
    pub(super) dirty: bool,
}

#[derive(Default)]
pub(in crate::conn) struct RoundRobin {
    /// The cursor names a linked member of this pool until removal.
    pub(super) cursor: Option<slot::Index>,
}

#[derive(Default)]
pub(in crate::conn) struct Core {
    pub(super) queue: keyed::Fifo<slot::Index>,
    pub(super) length: u32,
}

pub(in crate::conn) struct Plane<P> {
    pub(super) core: Core,
    pub(super) policy: P,
}

impl Core {
    fn link<Side, Value, Auxiliary>(
        &mut self,
        entry: &mut slot::Occupied<'_, Side, Value, Auxiliary>,
    ) -> ControlFlow<()> {
        if let Ok(vacant) = keyed::Slot::try_vacant(slot::Activity::new(entry, &mut self.queue)) {
            vacant.push::<false>();
            self.length += 1;
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }
}

impl Policy for HeadOnly {
    fn set_active<Side, Value, Auxiliary>(
        &mut self,
        core: &mut Core,
        entry: &mut slot::Occupied<'_, Side, Value, Auxiliary>,
        active: bool,
    ) {
        if active {
            if core.link(entry).is_break() {
                self.dirty = true;
            }
            return;
        }
        if let Ok(member) = keyed::Slot::try_new(slot::Activity::new(entry, &mut core.queue)) {
            self.remove(member, &mut core.length);
        }
    }

    fn remove<Side, V, A>(
        &mut self,
        member: keyed::Slot<slot::Activity<'_, '_, Side, V, A>>,
        length: &mut u32,
    ) {
        member.remove();
        *length -= 1;
        if *length == 0 {
            *self = Self::default();
        }
    }
}

impl Policy for RoundRobin {
    fn set_active<Side, Value, Auxiliary>(
        &mut self,
        core: &mut Core,
        entry: &mut slot::Occupied<'_, Side, Value, Auxiliary>,
        active: bool,
    ) {
        if active {
            let index = entry.node;
            let first = core.length == 0;
            let _ = core.link(entry);
            if first {
                self.cursor = Some(index);
            }
            return;
        }
        if let Ok(member) = keyed::Slot::try_new(slot::Activity::new(entry, &mut core.queue)) {
            self.remove(member, &mut core.length);
        }
    }

    fn remove<Side, V, A>(
        &mut self,
        member: keyed::Slot<slot::Activity<'_, '_, Side, V, A>>,
        length: &mut u32,
    ) {
        let cursor =
            (self.cursor == Some(member.key())).then(|| member.successor().map(|next| *next.key()));
        let vacant = member.remove().release();
        *length -= 1;
        if let Some(next) = cursor {
            self.cursor = next.or_else(|| vacant.front());
        }
    }
}

impl<P: Policy> Plane<P> {
    pub(super) fn new() -> Self {
        Self {
            core: Core::default(),
            policy: P::default(),
        }
    }

    pub(in crate::conn) fn set_active<Side, Value, Auxiliary>(
        &mut self,
        entry: &mut slot::Occupied<'_, Side, Value, Auxiliary>,
        active: bool,
    ) {
        self.policy.set_active(&mut self.core, entry, active);
    }
}

impl<P> Plane<P> {
    pub(in crate::conn) fn length(&self) -> usize {
        self.core.length as usize
    }
}

const _: () = {
    assert!(mem::size_of::<HeadOnly>() == 2 * mem::size_of::<u32>());
    assert!(mem::size_of::<RoundRobin>() == mem::size_of::<u32>());
    assert!(
        mem::size_of::<Plane<HeadOnly>>() == mem::size_of::<Core>() + mem::size_of::<HeadOnly>()
    );
    assert!(mem::size_of::<Plane<RoundRobin>>() == 4 * mem::size_of::<u32>());
};
