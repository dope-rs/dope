use std::{alloc::Layout, cell, marker, mem, ops, pin};

use o3::{
    alloc, depot,
    depot::{
        capacity,
        queue::{links, round},
    },
};

use crate::executor::task::storage::fixed::schedule;
use crate::{
    driver::schedule::ready::task::owner,
    executor::task::storage::fixed::schedule::ready::owned::{Dequeued, Prepared, Queue},
};

pub(super) struct Node {
    pub(super) hook: links::Hook,
    pub(super) lane: owner::Lane,
}

pub(super) struct Owner {
    pub(super) generation: cell::Cell<Option<owner::Generation>>,
    pub(super) bound: cell::Cell<u64>,
    pub(super) chain: links::raw::Chain,
}

impl Owner {
    pub(super) fn release(&self) {
        self.bound.set(self.bound.get() - 1);
    }

    fn join<'a, S>(
        &'a self,
        store: &'a Store<S>,
        lane: owner::Lane,
    ) -> round::raw::Join<'a, Store<S>, [depot::raw::Node<Owner>]> {
        round::raw::Join {
            hooks: store,
            lanes: store.block.as_ref(),
            entries: &self.chain,
            active: &store.first,
            index: lane.position().into(),
        }
    }
}

struct Extent {
    tasks: capacity::Count,
    owners: owner::Capacity,
}

// SAFETY: both admitted counts fit the aligned, disjoint owner and task planes.
unsafe impl alloc::raw::Shape for Extent {
    type Root = depot::raw::Node<Owner>;
    type Tail = cell::Cell<mem::MaybeUninit<Node>>;
    type Extra = ();
    type Last = ();

    fn len(&self) -> usize {
        self.owners.count().get() as usize
    }

    fn tail_len(&self) -> usize {
        self.tasks.get()
    }

    fn layout(&self) -> Layout {
        const {
            assert!(usize::BITS >= 64);
            assert!(mem::align_of::<Self::Root>() >= mem::align_of::<Self::Tail>());
            assert!(
                (u32::MAX as usize) * (mem::size_of::<Self::Tail>() + mem::size_of::<Self::Root>())
                    + mem::align_of::<Self::Root>()
                    <= isize::MAX as usize
            );
        }
        let size = self.offset() + self.tasks.get() * mem::size_of::<Self::Tail>();
        unsafe { Layout::from_size_align_unchecked(size, mem::align_of::<Self::Root>()) }
    }
}

pub(super) struct Store<S> {
    block: alloc::raw::Block<Extent, (), (), depot::raw::Node<Owner>>,
    first: links::raw::Cycle,
    source: marker::PhantomData<fn(S) -> S>,
}

// SAFETY: each linked task index selects one initialized, stable hook for its entire membership.
unsafe impl<S> depot::raw::Hooks for Store<S> {
    unsafe fn hook_raw(&self, index: links::Index) -> &links::Hook {
        &self.node(index).hook
    }
}

impl<S> Store<S> {
    pub(super) fn try_new(
        tasks: capacity::Count,
        owners: owner::Capacity,
    ) -> Result<Self, alloc::Error> {
        let mut memory = alloc::raw::Uninit::try_new(Extent { tasks, owners })?;
        for (index, row) in memory.planes_mut().0.iter_mut().enumerate() {
            row.write(depot::raw::Node::vacant(
                Owner {
                    generation: cell::Cell::new(None),
                    bound: cell::Cell::new(0),
                    chain: links::raw::Chain::new(),
                },
                index as u32,
                u32::MAX,
            ));
        }
        // SAFETY: every owner is initialized; Cell<MaybeUninit<Node>> permits the untouched task bytes.
        Ok(Self {
            block: unsafe { memory.finish((), ()) },
            first: links::raw::Cycle::new(),
            source: marker::PhantomData,
        })
    }

    fn cell(&self, index: links::Index) -> &cell::Cell<mem::MaybeUninit<Node>> {
        // SAFETY: Queue admits this index against this exact task extent before attachment.
        unsafe { self.block.tail().get_unchecked(index.get()) }
    }

    pub(super) fn node(&self, index: links::Index) -> &Node {
        // SAFETY: attached residents stay initialized until their exclusive vacancy is restored.
        unsafe { (&*self.cell(index).as_ptr()).assume_init_ref() }
    }

    pub(super) fn get(&self, lane: owner::Lane) -> Option<&Owner> {
        self.block.as_ref().get(lane.index()).map(ops::Deref::deref)
    }

    pub(super) fn owner(&self, lane: owner::Lane) -> &Owner {
        // SAFETY: the attached task or active ring retains this physical lane.
        ops::Deref::deref(unsafe { self.block.as_ref().get_unchecked(lane.index()) })
    }

    pub(super) fn front(&self) -> Option<(owner::Lane, links::Index)> {
        let lane = owner::Lane::from(self.first.first()?.position());
        // SAFETY: active-ring membership retains this lane's nonempty FIFO.
        Some((lane, unsafe { self.owner(lane).chain.front_key() }))
    }
}

pub(in crate::executor::task::storage) struct Entry<'a, 'd, Source> {
    pub(in crate::executor::task::storage::fixed::schedule) queue: pin::Pin<&'a Queue<'d, Source>>,
    pub(in crate::executor::task::storage::fixed::schedule) index: links::Index,
    pub(in crate::executor::task::storage::fixed::schedule) lane: owner::Lane,
}

impl<'a, 'd, S> Entry<'a, 'd, S> {
    pub(super) fn idle(dequeued: Dequeued<'a, 'd, S>) -> Self {
        let entry = dequeued.0;
        // SAFETY: Dequeued consumes sole ownership of this detached task hook.
        unsafe { entry.queue.store.node(entry.index).vacant(entry.index) }.idle();
        entry
    }

    pub(in crate::executor::task::storage) fn enqueue(dequeued: Dequeued<'a, 'd, S>) {
        let entry = dequeued.0;
        let store = &entry.queue.store;
        let join = store.owner(entry.lane).join(store, entry.lane);
        // SAFETY: Dequeued retains exclusive ownership of the detached resident in this store.
        round::raw::Join::insert(unsafe { depot::raw::Proof::new((join, entry.index)) });
    }

    /// # Safety
    /// The just-published task slot and this reservation belong to the same queue.
    /// Its physical index has no live metadata loans from an earlier attachment.
    pub(in crate::executor::task::storage::fixed::schedule) unsafe fn attach(
        prepared: Prepared<'a, 'd, S>,
        index: links::Index,
    ) -> Dequeued<'a, 'd, S> {
        let prepared = mem::ManuallyDrop::new(prepared);
        let entry = Self {
            queue: prepared.queue,
            index,
            lane: prepared.lane,
        };
        let key = index.raw();
        entry
            .queue
            .store
            .cell(index)
            .set(mem::MaybeUninit::new(Node {
                hook: links::Hook::vacant(key, key),
                lane: entry.lane,
            }));
        Dequeued(entry)
    }

    pub(in crate::executor::task::storage::fixed::schedule) fn detach(
        attached: schedule::raw::Attached<'a, 'd, S>,
    ) {
        let store = &attached.queue.store;
        let index = attached.index;
        let node = store.node(index);
        let owner = store.owner(node.lane);
        let vacant = if index.is_linked(&node.hook) {
            let join = owner.join(store, node.lane);
            // SAFETY: the exclusive route owns this exact live membership.
            round::raw::Join::remove(unsafe { depot::raw::Proof::new((join, index)) })
        } else {
            // SAFETY: the exclusive route still owns this detached resident.
            unsafe { node.vacant(index) }
        };
        vacant.idle();
        owner.release();
    }

    pub(in crate::executor::task::storage::fixed::schedule) fn dequeue(
        self,
    ) -> Dequeued<'a, 'd, S> {
        let store = &self.queue.store;
        let join = store.owner(self.lane).join(store, self.lane);
        // SAFETY: the selected front survives append-only ingress synchronization until consumption.
        round::raw::Join::head::<true>(unsafe { depot::raw::Proof::new((join, self.index)) })
            .park();
        Dequeued(self)
    }
}

impl Node {
    /// # Safety
    /// The caller owns this exact, detached hook until the returned capability is consumed.
    unsafe fn vacant(&self, index: links::Index) -> links::Detached<'_> {
        links::Detached::from_source(unsafe { depot::raw::Proof::new((&self.hook, index)) })
    }
}

const _: () = {
    assert!(mem::size_of::<Node>() == 3 * mem::size_of::<u32>());
    assert!(mem::size_of::<depot::raw::Node<Owner>>() == 4 * mem::size_of::<u64>());
    assert!(!mem::needs_drop::<Node>());
    assert!(!mem::needs_drop::<depot::raw::Node<Owner>>());
    let word = mem::size_of::<usize>();
    assert!(mem::size_of::<Queue<'static, ()>>() == 6 * word);
    assert!(mem::size_of::<Prepared<'static, 'static, ()>>() == 2 * word);
    assert!(mem::size_of::<Dequeued<'static, 'static, ()>>() == 2 * word);
    assert!(mem::size_of::<Option<Dequeued<'static, 'static, ()>>>() == 2 * word);
    assert!(mem::size_of::<Store<()>>() == 4 * word);
};
