use std::{cell::Cell, marker, mem::MaybeUninit, ops};

use dope_sys::table::permit;
use o3::{
    alloc,
    alloc::array,
    base::num::Step,
    depot::{self, capacity, queue::links},
};

mod support;
pub(crate) use support::Support;

type Node<G> = depot::raw::Node<Cell<MaybeUninit<G>>>;

/// Central FIFO with one generation per registered slot.
#[repr(transparent)]
pub struct Fifo<G: Step, I: depot::raw::Compact> {
    slots: array::raw::Block<Node<G>, capacity::Count, links::raw::Chain>,
    index: marker::PhantomData<fn(I) -> I>,
}

impl<G: Step, I: depot::raw::Compact> Fifo<G, I> {
    fn take_inner<const CANCEL: bool>(&self, index: I, epoch: G) -> permit::State {
        let raw = index.into_raw() as usize;
        let Some(node) = self.slots.get(raw) else {
            return permit::State::Stale;
        };
        if node.hook().is_vacant(raw) {
            return permit::State::Gone;
        }
        // SAFETY: the admitted node has a linked or parked registration.
        unsafe { self.take_live::<CANCEL>(node, raw, epoch) }
    }

    /// # Safety
    /// The node is at this offset and has a linked or parked registration.
    unsafe fn take_live<const CANCEL: bool>(
        &self,
        node: &Node<G>,
        raw: usize,
        epoch: G,
    ) -> permit::State {
        use permit::State;

        // SAFETY: both the linked and parked hook retain the generation written at admission.
        let resident = unsafe { node.get().assume_init() };
        if resident != epoch {
            return State::Stale;
        }
        // SAFETY: this slot is within the admitted compact capacity.
        let index = unsafe { <links::Index as depot::raw::Word>::from_offset(raw) };
        let hook = node.hook();
        if hook.try_unpark(index).is_some() {
            return State::Granted;
        }
        if CANCEL {
            // SAFETY: this non-vacant, non-parked hook belongs to the sole FIFO.
            unsafe {
                self.slots
                    .state()
                    .detach_hook::<false, 0, _>(&*self.slots, index, hook)
            }
            .0
            .idle();
        }
        State::Waiting
    }
}

impl<G: Step, I: depot::raw::Compact> permit::Queue for Fifo<G, I> {
    type Generation = G;
    type Index = I;
    type Capability = Support;

    fn try_acquire() -> Result<Self::Capability, permit::Absent> {
        Ok(Support::Available)
    }

    fn arm(
        &self,
        &Support::Available: &Self::Capability,
        index: I,
        epoch: G,
    ) -> Result<(), permit::State> {
        let raw = index.into_raw() as usize;
        let node = self.slots.get(raw).ok_or(permit::State::Stale)?;
        let hook = node.hook();
        if !hook.is_vacant(raw) {
            // SAFETY: the admitted node has a linked or parked registration.
            return Err(unsafe { self.take_live::<false>(node, raw, epoch) });
        }
        node.set(MaybeUninit::new(epoch));
        // SAFETY: this represented vacancy owns its key and detached hook.
        unsafe {
            let index = <links::Index as depot::raw::Word>::from_offset(raw);
            self.slots
                .state()
                .link_back::<0, _>(&*self.slots, index, hook);
        }
        Ok(())
    }

    fn cancel(&self, &Support::Available: &Self::Capability, index: I, epoch: G) -> permit::State {
        self.take_inner::<true>(index, epoch)
    }

    fn take(&self, &Support::Available: &Self::Capability, index: I, epoch: G) -> permit::State {
        self.take_inner::<false>(index, epoch)
    }

    fn grant_one(&self, &Support::Available: &Self::Capability) -> Option<(I, G)> {
        let index = self.slots.state().first()?;
        // SAFETY: the front is in the admitted index domain and owns its initialized key.
        unsafe {
            let node = self.slots.get_unchecked(index.get());
            self.slots
                .state()
                .detach_hook::<true, 0, _>(&*self.slots, index, node.hook())
                .0
                .park();
            Some((I::from_raw(index.raw()), node.get().assume_init()))
        }
    }
}

impl<G: Step, I: depot::raw::Compact> permit::Create for Fifo<G, I> {
    fn try_new(capacity: usize) -> Result<Self, alloc::Error> {
        if capacity > u32::MAX as usize || (capacity != 0 && capacity - 1 > I::MAX as usize) {
            return Err(alloc::Error::Overflow);
        }
        let mut fill = array::raw::Fill::new(array::raw::Block::try_new(
            capacity::Count::new(capacity as u32),
            links::raw::Chain::new(),
        )?);
        let slots = loop {
            fill = match fill.next() {
                ops::ControlFlow::Continue(vacant) => {
                    let index = vacant.index();
                    let node = depot::raw::Node::vacant(
                        Cell::new(MaybeUninit::uninit()),
                        index as u32,
                        u32::MAX,
                    );
                    vacant.insert(node)
                }
                ops::ControlFlow::Break(block) => break block,
            };
        };
        Ok(Self {
            slots,
            index: marker::PhantomData,
        })
    }
}
