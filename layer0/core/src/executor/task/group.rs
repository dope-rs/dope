use core::{cell, mem, mem::MaybeUninit, pin, task::Poll};

use o3::{
    depot::{array, array::bits},
    mem::slot,
};

use crate::{
    driver::schedule::{
        app,
        ready::task::{self, topology},
    },
    executor::task::Fiber,
    executor::task::context,
    executor::task::context::wake,
    executor::task::storage::slots::{Bindings, Index},
};

enum DomainTag {}

/// Failure to reserve the exact driver task domain for a group.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(transparent)]
pub struct Error(task::Error);

#[must_use = "a group drive failure must be handled"]
pub struct Drive<const N: usize> {
    completed: bits::Set<Index<N>, N>,
    pub error: Option<Error>,
}

impl<const N: usize> Drive<N> {
    pub fn completed(&self) -> array::Len<N> {
        self.completed.len()
    }
}

/// Inline streaming group for 1 through 16 homogeneous fibers.
/// Slots, bindings, readiness, and membership stay resident; wakes produced
/// while polling enter the next stable batch.
#[pin_project::pin_project(PinnedDrop)]
pub struct Group<'d, F, const N: usize> {
    #[pin]
    slots: [MaybeUninit<F>; N],
    #[pin]
    bindings: Bindings<'d, N>,
    #[pin]
    ready: Ready<'d, N>,
    domain: task::Domain<'d, DomainTag, N>,
}

/// Exclusive proof that one group slot remains vacant.
#[must_use = "a vacancy must be filled before the fiber can run"]
#[repr(C)]
pub struct Vacant<'group, 'd, F, const N: usize> {
    group: pin::Pin<&'group mut Group<'d, F, N>>,
    slot: Vacancy<N>,
}

impl Error {
    /// Returns the exact driver-domain failure without conversion or erasure.
    pub const fn domain(&self) -> &task::Error {
        &self.0
    }
}

impl<'d, F, const N: usize> Group<'d, F, N> {
    /// Reserves the exact driver task domain without allocating group storage.
    pub fn try_new<'a>(
        mut target: slot::raw::Vacant<'a, Self>,
        parent: wake::RootWaker<'d>,
    ) -> Result<slot::Occupied<'a, Self>, Error> {
        let (ready, domain) = Self::admit(parent, bits::Set::EMPTY)?;
        let pointer = target.get_mut().as_mut_ptr();
        // SAFETY: this vacant slot is exclusive; slots contains only MaybeUninit.
        // Every other field is initialized before the occupied owner is issued.
        unsafe {
            (&raw mut (*pointer).bindings).write(Bindings::new());
            (&raw mut (*pointer).ready).write(ready);
            (&raw mut (*pointer).domain).write(domain);
            Ok(target.assume_init())
        }
    }

    /// Reserves the task domain and schedules every input in array order.
    pub fn try_with(parent: wake::RootWaker<'d>, fibers: [F; N]) -> Result<Self, Error> {
        let (ready, domain) = Self::admit(parent, bits::Set::EMPTY.complement())?;
        domain.wake_parent();
        Ok(Self {
            slots: fibers.map(MaybeUninit::new),
            bindings: Bindings::new(),
            ready,
            domain,
        })
    }

    fn admit(
        parent: wake::RootWaker<'d>,
        live: bits::Set<Index<N>, N>,
    ) -> Result<(Ready<'d, N>, task::Domain<'d, DomainTag, N>), Error> {
        const { assert!(N > 0 && N <= 16) };
        let parent: wake::Waker<'d> = parent.into();
        let ready = Ready::try_new(parent.0, live).map_err(Error)?;
        let domain = task::Domain::try_new(parent.0).map_err(Error)?;
        Ok((ready, domain))
    }

    pub fn len(&self) -> array::Len<N> {
        self.ready.len()
    }

    /// Whether an inserted or woken member is ready for a stable batch.
    pub fn is_ready(&self) -> bool {
        self.ready.is_ready()
    }

    /// Borrows the group exclusively only when one inline slot is available.
    pub fn vacant(self: pin::Pin<&mut Self>) -> Option<Vacant<'_, 'd, F, N>> {
        let slot = self.ready.vacant()?;
        Some(Vacant { group: self, slot })
    }
}

impl<'d, F, const N: usize> Group<'d, F, N>
where
    F: Fiber<'d>,
{
    pub fn drive_ready<'group, 'out, 'call, 'turn>(
        self: pin::Pin<&'group mut Self>,
        context: &'call mut context::Context<'turn, 'd>,
        output: slot::raw::Vacant<'out, Drive<N>>,
    ) -> Drain<'group, 'out, 'call, 'turn, 'd, F, N>
    where
        'd: 'turn,
    {
        Drain::new(self, context, output, false)
    }

    pub fn drive_admit<'group, 'out, 'call, 'turn>(
        self: pin::Pin<&'group mut Self>,
        admit: context::raw::Admission<'call, 'turn, 'd>,
        output: slot::raw::Vacant<'out, Drive<N>>,
    ) -> Drain<'group, 'out, 'call, 'turn, 'd, F, N>
    where
        'd: 'turn,
    {
        Drain::new(self, admit.into_context(), output, true)
    }
}

impl<'group, 'd, F, const N: usize> Vacant<'group, 'd, F, N> {
    /// Fills the proven task-domain vacancy and schedules its initial poll.
    pub fn insert(self, fiber: F) {
        let this = self.group.project();
        let slot = self.slot.index().project(this.slots);
        // SAFETY: this group's vacancy excludes initialized and retired slots.
        unsafe { slot.get_unchecked_mut() }.write(fiber);
        this.ready.as_ref().fill(self.slot);
        this.domain.wake_parent();
    }
}

#[pin_project::pinned_drop]
impl<'d, F, const N: usize> PinnedDrop for Group<'d, F, N> {
    fn drop(self: pin::Pin<&mut Self>) {
        let mut this = self.project();
        let mut live = this.ready.live();
        while let Some(index) = live.first() {
            live.remove(index);
            if let Some(bound) = task::raw::Binding::get(this.bindings.as_ref().at(index)) {
                // SAFETY: this node was admitted by this group's exact domain.
                let _ = unsafe { bound.reclaim(this.domain) };
            }
            let slot = index.project(this.slots.as_mut());
            // SAFETY: live retains each initialized fiber until this sole drop.
            unsafe { slot.get_unchecked_mut().assume_init_drop() };
        }
    }
}

const _: () = assert!(mem::size_of::<Drive<16>>() == 4 * mem::size_of::<usize>());

#[derive(Clone, Copy)]
#[repr(C, align(8))]
struct State<const N: usize> {
    current: bits::Set<Index<N>, N>,
    next: bits::Set<Index<N>, N>,
    live: bits::Set<Index<N>, N>,
}

struct Ready<'d, const N: usize> {
    members: cell::Cell<State<N>>,
    endpoint: topology::Endpoint<'d, Index<N>>,
}

#[repr(transparent)]
struct Vacancy<const N: usize>(Index<N>);

impl<const N: usize> Vacancy<N> {
    const fn index(&self) -> Index<N> {
        self.0
    }
}

pub struct Drain<'group, 'out, 'call, 'turn, 'd: 'turn, F, const N: usize> {
    slots: pin::Pin<&'group mut [MaybeUninit<F>; N]>,
    bindings: pin::Pin<&'group Bindings<'d, N>>,
    ready: pin::Pin<&'group Ready<'d, N>>,
    domain: &'group mut task::Domain<'d, DomainTag, N>,
    endpoint: Option<topology::Drain<'group, 'd, Index<N>>>,
    context: &'call mut context::Context<'turn, 'd>,
    output: slot::Occupied<'out, Drive<N>>,
    initial: bool,
}

impl<'group, 'out, 'call, 'turn, 'd: 'turn, F, const N: usize>
    Drain<'group, 'out, 'call, 'turn, 'd, F, N>
{
    fn new(
        group: pin::Pin<&'group mut Group<'d, F, N>>,
        context: &'call mut context::Context<'turn, 'd>,
        output: slot::raw::Vacant<'out, Drive<N>>,
        initial: bool,
    ) -> Self {
        let this = group.project();
        let ready = this.ready.into_ref();
        let mut state = ready.members.get();
        if state.current.is_empty() {
            let next = state.next.intersect(state.live);
            if !next.is_empty() {
                state.current = next;
                state.next = state.next.without(state.live);
                ready.members.set(state);
            }
        }
        Self {
            slots: this.slots,
            bindings: this.bindings.into_ref(),
            ready,
            domain: this.domain,
            endpoint: ready.get_ref().endpoint.drain(),
            context,
            output: output.insert(Drive {
                completed: bits::Set::EMPTY,
                error: None,
            }),
            initial,
        }
    }

    pub fn finish(
        self,
    ) -> (
        slot::Occupied<'out, Drive<N>>,
        &'call mut context::Context<'turn, 'd>,
    ) {
        let Self {
            endpoint,
            context,
            output,
            ..
        } = self;
        drop(endpoint);
        (output, context)
    }
}

impl<'turn, 'd: 'turn, F: Fiber<'d>, const N: usize> Iterator
    for Drain<'_, '_, '_, 'turn, 'd, F, N>
{
    type Item = F::Output;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let mut state = self.ready.members.get();
            let index = if self.initial {
                let index = if let Some(index) = state.current.first() {
                    state.current.remove(index);
                    self.ready.members.set(state);
                    index
                } else {
                    let Some(endpoint) = self.endpoint.as_mut() else {
                        break;
                    };
                    let Some(index) = endpoint.pop() else {
                        break;
                    };
                    index
                };
                self.initial = false;
                index
            } else if let Some(index) = state.current.first() {
                let Some(_permit) = self.context.work().permit() else {
                    self.context.requeue();
                    return None;
                };
                state.current.remove(index);
                self.ready.members.set(state);
                index
            } else {
                let Some(endpoint) = self.endpoint.as_mut() else {
                    break;
                };
                match endpoint.next(self.context.work()) {
                    app::Next::Item(index, _permit) => index,
                    app::Next::Empty => break,
                    app::Next::Exhausted(_) => {
                        self.context.requeue();
                        return None;
                    }
                }
            };
            let attach = self.ready.attach(index);
            let mut slot = index.project(self.slots.as_mut());
            let node = self.bindings.at(index);
            let bound = match task::raw::Binding::get(node) {
                Some(bound) => bound,
                None => {
                    let admit = match self.domain.try_admit() {
                        Ok(admit) => admit,
                        Err(error) => {
                            let mut state = self.ready.members.get();
                            state.next.insert(index);
                            self.ready.members.set(state);
                            self.output.get_mut().error.get_or_insert(Error(error));
                            return None;
                        }
                    };
                    // SAFETY: this vacant pinned node and edge belong to this domain.
                    unsafe { task::raw::Binding::bind_leased(node, admit, attach) }
                }
            };
            let wake = wake::Waker::from_parent(bound.waker());
            let poll = {
                // SAFETY: selection retains this initialized fiber in its final pinned slot.
                let fiber = unsafe {
                    slot.as_mut()
                        .map_unchecked_mut(|slot| slot.assume_init_mut())
                };
                let mut child = self.context.child(wake);
                F::poll(context::PollCall {
                    fiber,
                    context: &mut child,
                })
            };
            let Poll::Ready(output) = poll else {
                continue;
            };
            // SAFETY: this node was admitted by this group's exact domain.
            let claim = unsafe { bound.reclaim(self.domain) };
            let mut state = self.ready.members.get();
            match claim {
                task::Reclaim::Reusable => state.next.remove(index),
                task::Reclaim::Retired => state.next.insert(index),
            }
            state.live.remove(index);
            self.ready.members.set(state);
            // SAFETY: reclaim detached this exact live slot before its sole drop.
            unsafe { slot.get_unchecked_mut().assume_init_drop() };
            self.output.get_mut().completed.insert(index);
            return Some(output);
        }
        if self.ready.is_ready() {
            self.context.requeue();
        }
        None
    }
}

impl<'d, const N: usize> Ready<'d, N> {
    fn try_new(
        parent: task::Parent<'d>,
        live: bits::Set<Index<N>, N>,
    ) -> Result<Self, task::Error> {
        Ok(Self {
            members: cell::Cell::new(State {
                current: bits::Set::EMPTY,
                next: live,
                live,
            }),
            endpoint: topology::Endpoint::try_new(parent)?,
        })
    }

    fn vacant(&self) -> Option<Vacancy<N>> {
        let state = self.members.get();
        let index = state.live.union(state.next).complement().first()?;
        Some(Vacancy(index))
    }

    fn fill(self: pin::Pin<&Self>, slot: Vacancy<N>) {
        let mut state = self.members.get();
        state.live.insert(slot.0);
        state.next.insert(slot.0);
        self.members.set(state);
    }

    fn attach<'a>(self: pin::Pin<&'a Self>, index: Index<N>) -> topology::Edge<'a, 'd, Index<N>> {
        self.get_ref().endpoint.attach(index)
    }

    fn is_ready(&self) -> bool {
        let state = self.members.get();
        let ready = state.current.union(state.next).intersect(state.live);
        !ready.is_empty() || !self.endpoint.is_empty()
    }

    fn len(&self) -> array::Len<N> {
        self.live().len()
    }

    fn live(&self) -> bits::Set<Index<N>, N> {
        self.members.get().live
    }
}

const _: () = {
    assert!(core::mem::size_of::<State<16>>() == core::mem::size_of::<u64>());
    assert!(core::mem::align_of::<State<16>>() == core::mem::align_of::<u64>());
    assert!(core::mem::size_of::<cell::Cell<State<16>>>() == core::mem::size_of::<u64>());
    assert!(core::mem::size_of::<Ready<'static, 16>>() == 3 * core::mem::size_of::<usize>());
};
