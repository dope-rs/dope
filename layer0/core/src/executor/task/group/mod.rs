use core::{mem, mem::MaybeUninit, pin};

use o3::{
    depot::{array, array::bits},
    mem::slot,
};

use crate::{
    driver::schedule::ready::task,
    executor::task as abi,
    executor::task::context,
    executor::task::context::wake,
    executor::task::{
        group::ready::Ready,
        storage::slots::{Bindings, Index},
    },
};

mod ready;

pub use ready::Drain;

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
    slot: ready::Vacancy<N>,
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
    F: abi::Fiber<'d>,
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
        admit: context::Admission<'call, 'turn, 'd>,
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
