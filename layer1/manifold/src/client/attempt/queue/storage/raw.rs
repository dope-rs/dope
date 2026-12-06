use std::{
    cell::{Cell, UnsafeCell},
    mem::ManuallyDrop,
    num::NonZero,
    task::Poll,
};

use dope_core::driver::{route::Identity, schedule::ready::wake::Waker};
use dope_net::Transport;
use o3::base::num::bounded;
use o3::depot::{
    self,
    arena::slab::{self, key::Generation},
    index,
    queue::{links, tagged},
};

use crate::client::attempt::{
    self,
    queue::{
        self,
        entry::Entry,
        mailbox,
        storage::{self, Node, Resident, Table},
    },
};
use crate::network::conn::pool;

/// # Safety
/// The caller retains this table's initialized, unborrowed slot at index.
pub(in crate::client::attempt::queue) unsafe fn admit<'a, 'd, T: Transport, ID: Identity>(
    table: &'a Table<'d, T, ID>,
    index: links::Index,
) -> Resident<'a, 'd, T, ID> {
    // SAFETY: the retained proof admits the original resident without a second busy probe.
    let live = unsafe { depot::raw::Proof::<_, index::Unborrowed<()>>::new((&table.nodes, index)) };
    slab::Cell::from_live(live)
}

fn id<'d, ID: Identity>(index: links::Index, epoch: Generation) -> attempt::Id<'d, ID> {
    attempt::Id {
        handle: storage::Key::new(bounded::raw::U32::from_one(index.position()), epoch),
    }
}

fn pop<'a, 'd, const CANCELLED: bool, T: Transport, ID: Identity>(
    table: &'a Table<'d, T, ID>,
) -> Option<(attempt::Id<'d, ID>, Resident<'a, 'd, T, ID>)> {
    let index = table.heads[CANCELLED as usize].first()?;
    // SAFETY: this head retains the initialized, unborrowed row. No user code
    // runs before the exact front is unlinked from its admitted native lane.
    let row = unsafe { admit(table, index) };
    unsafe {
        row.get().hook.unlink_front(
            table,
            const { NonZero::<u32>::MIN.saturating_add(u32::MAX - 1 - CANCELLED as u32) },
            index,
        );
    }
    Some((id(index, row.key().generation()), row))
}

pub(in crate::client::attempt::queue) fn cancelled<'d, T: Transport, ID: Identity>(
    table: &Table<'d, T, ID>,
) -> Option<(attempt::Id<'d, ID>, pool::Key<'d, ID>)> {
    let (key, mut row) = pop::<true, _, _>(table)?;
    // SAFETY: only cancellation publishes to the second head, retaining the binding.
    let binding = unsafe { Node::state(&mut row).cancel() };
    row.discard();
    Some((key, binding))
}

pub(in crate::client::attempt::queue) fn open<'d, T: Transport, ID: Identity>(
    table: &Table<'d, T, ID>,
) -> Option<(attempt::Id<'d, ID>, attempt::StreamTarget<T>)> {
    let (key, mut row) = pop::<false, _, _>(table)?;
    table.clear(key);
    // SAFETY: only initialized Queued plans reach this lane.
    Some((key, unsafe { Node::state(&mut row).open() }))
}

pub(in crate::client::attempt::queue) fn defer<'d, T: Transport, ID: Identity>(
    table: &Table<'d, T, ID>,
    key: attempt::Id<'d, ID>,
    plan: attempt::StreamTarget<T>,
) -> Result<(), storage::Error<attempt::Tag<'d, ID>>> {
    let mut row = table.try_slot(key)?;
    *Node::state(&mut row) = Entry::queued(plan);
    table.deferred.set(Some(key));
    let index = key.handle.index().into();
    table.detach(&row, index);
    // SAFETY: the exact initialized row is now detached from its old lane.
    unsafe { push::<true, _, _>(table, &row, index) };
    Ok(())
}

unsafe fn push<'d, const FRONT: bool, T: Transport, ID: Identity>(
    table: &Table<'d, T, ID>,
    row: &Resident<'_, 'd, T, ID>,
    index: links::Index,
) {
    // SAFETY: both producers retain this exact detached, initialized row of the first lane.
    unsafe {
        row.get()
            .hook
            .push::<FRONT, _>(table, NonZero::<u32>::MAX, index)
    };
}

pub(in crate::client::attempt::queue) fn reserve<'a, 'd, T: Transport, C, O, ID: Identity>(
    domain: &'a mailbox::Domain<'d, T, C, O, ID>,
) -> Result<mailbox::Vacant<'a, 'd, T, C, O, ID>, slab::Vacancy> {
    let table = &domain.table;
    let free = table.nodes.try_vacancy()?.reserve();
    // SAFETY: both planes are allocated to the same capacity at domain admission.
    let slot = unsafe { domain.slots.get_unchecked(free.index().get()) };
    slot.state.set(State::Reserved);
    Ok(mailbox::Vacant {
        slot: Reservation(slot),
        table,
        free,
    })
}

pub(in crate::client::attempt::queue) fn publish<'a, 'd, T: Transport, C, O, ID: Identity>(
    vacancy: mailbox::Vacant<'a, 'd, T, C, O, ID>,
    context: C,
    plan: attempt::StreamTarget<T>,
) -> mailbox::Lease<'a, 'd, T, C, O, ID> {
    let mailbox::Vacant { table, free, slot } = vacancy;
    let index = free.index();
    let epoch = free.key().generation();
    let row = free.occupy(Node::new(index, Entry::queued(plan)));
    // SAFETY: this reservation initialized the detached hook at this exact index.
    unsafe { push::<false, _, _>(table, &row, index) };
    let slot = ManuallyDrop::new(slot).0;
    // SAFETY: the unique reservation initializes its own receipt before returning a lease.
    unsafe { (&raw mut (*slot.value.get()).pending).write(ManuallyDrop::new((context, None))) };
    slot.state.set(State::Pending(epoch));
    mailbox::Lease { slot, table, index }
}

// SAFETY: construction validates the immutable slab extent and its two private heads.
unsafe impl<'d, T: Transport, ID: Identity> depot::raw::TagStore for Table<'d, T, ID> {
    type Head = links::raw::Chain;
    type Heads = [links::raw::Chain; 2];
    fn heads(&self) -> &Self::Heads {
        &self.heads
    }
    unsafe fn hook(&self, index: links::Index) -> &tagged::raw::Hook {
        // SAFETY: the private link retains initialization; hook is disjoint from payload access.
        unsafe {
            let node = slab::Cell::value_ptr(depot::raw::Proof::<_, index::Initialized<()>>::new(
                (&self.nodes, index),
            ));
            &(*node).hook
        }
    }
}

#[derive(Clone, Copy)]
enum State {
    Vacant,
    Reserved,
    Pending(Generation),
    Settled(Generation),
}

pub(in crate::client::attempt::queue) struct Slot<'d, C, O> {
    state: Cell<State>,
    value: UnsafeCell<Value<'d, C, O>>,
}

union Value<'d, C, O> {
    vacant: (),
    pending: ManuallyDrop<(C, Option<Waker<'d>>)>,
    settled: ManuallyDrop<O>,
}

pub(in crate::client::attempt::queue) struct Reservation<'a, 'd, C, O>(&'a Slot<'d, C, O>);

impl<'d, C, O> Slot<'d, C, O> {
    pub(in crate::client::attempt::queue) const fn new() -> Self {
        Self {
            state: Cell::new(State::Vacant),
            value: UnsafeCell::new(Value { vacant: () }),
        }
    }

    pub(in crate::client::attempt::queue) fn try_settle<ID: Identity>(
        &self,
        key: attempt::Id<'d, ID>,
        outcome: O,
    ) -> Result<(C, Option<Waker<'d>>), (mailbox::Conflict<'d, ID>, O)> {
        use mailbox::Conflict;
        let error = match self.state.get() {
            State::Vacant => Conflict::Vacant(key),
            State::Reserved => Conflict::Busy(key),
            State::Pending(epoch) if epoch == key.generation() => {
                let ptr = self.value.get();
                // SAFETY: the admitted epoch owns the pending field; no user code runs
                // between moving its values and publishing the outcome.
                let prior = unsafe {
                    let prior = ManuallyDrop::take(&mut (*ptr).pending);
                    (&raw mut (*ptr).settled).write(ManuallyDrop::new(outcome));
                    prior
                };
                self.state.set(State::Settled(epoch));
                return Ok(prior);
            }
            State::Pending(epoch) => Conflict::Pending {
                key,
                current: id(key.index().into(), epoch),
            },
            State::Settled(epoch) => Conflict::Settled {
                key,
                current: id(key.index().into(), epoch),
            },
        };
        Err((error, outcome))
    }

    /// The caller has made this exact former state inaccessible before either destructor runs.
    unsafe fn discard(&self, prior: State) -> Option<Generation> {
        let ptr = self.value.get();
        match prior {
            State::Pending(epoch) => {
                unsafe { ManuallyDrop::drop(&mut (*ptr).pending) };
                Some(epoch)
            }
            State::Settled(epoch) => {
                unsafe { ManuallyDrop::drop(&mut (*ptr).settled) };
                Some(epoch)
            }
            State::Vacant | State::Reserved => None,
        }
    }

    /// The occupied settled field has been unlinked and is consumed exactly once.
    unsafe fn outcome(&self) -> O {
        unsafe { ManuallyDrop::take(&mut (*self.value.get()).settled) }
    }
}

impl<C, O> Drop for Slot<'_, C, O> {
    fn drop(&mut self) {
        let prior = self.state.replace(State::Vacant);
        // SAFETY: the table is being destroyed and the slot is already vacant.
        unsafe { self.discard(prior) };
    }
}

impl<C, O> Drop for Reservation<'_, '_, C, O> {
    fn drop(&mut self) {
        self.0.state.set(State::Vacant);
    }
}

fn release<'a, 'd, T: Transport, C, O, ID: Identity>(
    owner: &mailbox::Lease<'a, 'd, T, C, O, ID>,
    epoch: Generation,
) -> queue::Lease<'a, 'd, T, ID> {
    // SAFETY: each caller consumed the active field in this owner's own slot.
    // The queue generation remains pinned through payload destruction or transfer.
    let key = id(owner.index, epoch);
    queue::Lease::new(unsafe { queue::Held::new((owner.table, key)) })
}

pub(in crate::client::attempt::queue) fn poll<'a, 'd, T: Transport, C, O, ID: Identity>(
    owner: &mut mailbox::Lease<'a, 'd, T, C, O, ID>,
    waiter: Waker<'d>,
) -> Poll<(O, queue::Lease<'a, 'd, T, ID>)> {
    let slot = owner.slot;
    match slot.state.get() {
        State::Pending(_) => {
            // SAFETY: the lease pins this exact pending slot; replacing its Copy waker runs no user code.
            unsafe { (&mut (*slot.value.get()).pending).1 = Some(waiter) };
            Poll::Pending
        }
        State::Settled(epoch) => {
            slot.state.set(State::Vacant);
            // SAFETY: the settled field was just taken and no callback intervened.
            Poll::Ready((unsafe { slot.outcome() }, release(owner, epoch)))
        }
        State::Vacant | State::Reserved => Poll::Pending,
    }
}

pub(in crate::client::attempt::queue) fn cancel<T: Transport, C, O, ID: Identity>(
    owner: mailbox::Lease<'_, '_, T, C, O, ID>,
) -> mailbox::Cancellation<O> {
    let owner = ManuallyDrop::new(owner);
    let slot = owner.slot;
    let prior = slot.state.replace(State::Vacant);
    if let State::Settled(epoch) = prior {
        // SAFETY: cancellation has exclusive ownership of this settled value.
        let outcome = unsafe { slot.outcome() };
        release(&owner, epoch).cancel();
        return mailbox::Cancellation::Settled(outcome);
    }
    // SAFETY: vacancy was published before any pending context can reenter.
    if let Some(epoch) = unsafe { slot.discard(prior) } {
        release(&owner, epoch).cancel();
    }
    mailbox::Cancellation::Pending
}

pub(in crate::client::attempt::queue) fn discard<T: Transport, C, O, ID: Identity>(
    owner: &mut mailbox::Lease<'_, '_, T, C, O, ID>,
) {
    let prior = owner.slot.state.replace(State::Vacant);
    // SAFETY: the queue generation remains pinned while its active field is destroyed in place.
    if let Some(epoch) = unsafe { owner.slot.discard(prior) } {
        release(owner, epoch).cancel();
    }
}

const _: () = {
    assert!(size_of::<Slot<'static, (), ()>>() == 3 * size_of::<usize>());
    assert!(size_of::<Slot<'static, u64, u64>>() == 4 * size_of::<usize>());
};
