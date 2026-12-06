use crate::reply;
use crate::reply::retain::grant::{amounts, entries};
use crate::reply::retain::pool::sealed::Resident;
use crate::reply::retain::pool::wake::Wake;
use crate::reply::{Length, layout, retain};
use o3::alloc;
use o3::alloc::array;
use o3::depot;
use o3::depot::arena::linked::fifo::ends;
use o3::mem::{self, credit::fair, rc};
use std::cell;
use std::marker;
use std::mem::size_of;
use std::num::NonZero;
const END: u32 = u32::MAX - 1;
const VACANT: u32 = u32::MAX;

struct Row<'region> {
    wake: Wake<'region>,
    held: retain::raw::Counts,
}

pub(in crate::reply) struct Accounts<'region> {
    slots: array::raw::Block<Row<'region>, NonZero<u32>, retain::raw::Pools>,
    entries: cell::Cell<entries::Entries>,
    pub(super) chains: [Round<reply::raw::LaneIndex>; 3],
}

struct Links<'a, 'region> {
    accounts: &'a Accounts<'region>,
    part: fair::Axis<3>,
}

// SAFETY: every stored lane comes from this exact admitted array, and each axis
// always uses its own chain and each row's matching link.
unsafe impl Domain<reply::raw::LaneIndex> for Links<'_, '_> {
    fn chain(&self) -> &ends::Cell<Slot<reply::raw::LaneIndex>> {
        &self.accounts.chains[self.part.index()].chain
    }

    fn link(&self, index: reply::raw::LaneIndex) -> &Link<reply::raw::LaneIndex> {
        // SAFETY: Axis<3> selects one of the three links in this row.
        unsafe {
            self.accounts
                .wake(index)
                .links
                .get_unchecked(self.part.index())
        }
    }
}

impl<'region> Accounts<'region> {
    pub(super) fn try_new<const ONE: bool>(
        layout: layout::Layout<ONE>,
    ) -> Result<Self, alloc::Error> {
        let pools = retain::raw::Pools::new(layout.admission(), layout.payload());
        Ok(Self {
            slots: array::raw::Block::try_new(layout.lane_count(), pools)?.repeat_with(|| {
                const {
                    Row {
                        wake: Wake::new(),
                        held: retain::raw::Counts::new([0], [0; 3]),
                    }
                }
            }),
            entries: cell::Cell::new(entries::Entries::EMPTY),
            chains: [const { Round::new() }; 3],
        })
    }

    fn row(&self, lane: reply::raw::LaneIndex) -> &Row<'region> {
        // SAFETY: lane was admitted against the layout which allocated this array.
        unsafe { self.slots.get_unchecked(lane.get()) }
    }

    pub(super) fn wake(&self, lane: reply::raw::LaneIndex) -> &Wake<'region> {
        &self.row(lane).wake
    }

    pub(super) fn lane(
        &self,
        lane: reply::raw::LaneIndex,
    ) -> (&Wake<'region>, retain::raw::State<'_>) {
        let row = self.row(lane);
        (&row.wake, self.slots.state().state(&row.held))
    }

    pub(in crate::reply) fn state(&self, lane: reply::raw::LaneIndex) -> retain::raw::State<'_> {
        self.lane(lane).1
    }

    pub(super) fn queue(&self, part: fair::Axis<3>, lane: reply::raw::LaneIndex) {
        Links {
            accounts: self,
            part,
        }
        .push_back(lane);
    }

    pub(super) fn advance(&self, part: fair::Axis<3>) -> Option<reply::raw::LaneIndex> {
        self.chains[part.index()].advance(&Links {
            accounts: self,
            part,
        })
    }

    pub(in crate::reply) fn shared_slots(&self) -> [usize; 1] {
        self.slots.state().shared()
    }

    pub(in crate::reply) fn used_entries(&self) -> Length {
        Length::new(self.entries.get().get())
    }

    /// # Safety
    /// The returning owner consumes its matching source's exact outstanding amount once.
    pub(in crate::reply::retain) unsafe fn refund<A: mem::raw::Amount<3, usize>>(
        &self,
        lane: reply::raw::LaneIndex,
        amount: A,
    ) {
        unsafe { self.state(lane).release(amount) };
        let units = amount.get();
        for axis in A::AXES {
            if units[axis] != 0 {
                self.chains[axis].refund();
            }
        }
    }

    pub(in crate::reply) fn enter<const N: usize>(&self, amount: entries::Group<N>) {
        self.entries.set(self.entries.get().admit(amount));
    }

    /// # Safety
    /// The caller owns the outstanding entry units issued by this exact lane.
    pub(in crate::reply) unsafe fn release<const N: usize>(
        &self,
        source: retain::raw::State<'_>,
        amount: entries::Group<N>,
    ) {
        unsafe { source.give_entries(amount) };
        self.entries.set(self.entries.get().release(amount));
    }
}

pub(super) struct Queue(ends::Cell);

impl Queue {
    pub(super) const fn new() -> Self {
        Self(ends::Cell::empty())
    }

    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(super) fn push_retired(&self, states: &[Resident], retired: reply::raw::Retired) {
        let index = retired.index();
        // SAFETY: the arena's admission was minted for this pool's entry tail.
        let entry = unsafe { states.get_unchecked(index.get()) };
        self.push(states, index, entry);
    }

    pub(super) fn push(&self, states: &[Resident], index: reply::raw::Index, entry: &Resident) {
        let index = index.get() as u32;
        entry.next.set(u32::MAX);
        let previous = self.0.back();
        if let Some(tail) = previous {
            unsafe { states.get_unchecked(tail as usize) }
                .next
                .set(index);
        }
        ends::Cell::push_back(unsafe { depot::raw::Proof::new((&self.0, index, previous)) });
    }

    pub(super) fn pop<'a>(
        &self,
        states: &'a [Resident],
    ) -> Option<(reply::raw::Index, &'a Resident)> {
        let front = self.0.head()?;
        let index: reply::raw::Index = unsafe { depot::raw::Compact::from_raw(front) };
        let entry = unsafe { states.get_unchecked(index.get()) };
        unsafe { depot::raw::EndsPop::advance(&self.0, entry.next.get()) };
        Some((index, entry))
    }
}

/// One chain paired permanently with its exact stable link projection.
/// # Safety
/// Stored and operation-proved identities map injectively to stable, non-reentrant links in this chain.
pub(super) unsafe trait Domain<I: depot::raw::Compact> {
    fn chain(&self) -> &ends::Cell<Slot<I>>;

    fn link(&self, index: I) -> &Link<I>;

    /// Publishes `index` as this chain's back unless its link is already linked.
    fn push_back(&self, index: I) {
        let link = self.link(index);
        if link.is_linked() {
            return;
        }
        link.begin();
        push(self, index);
    }
}

#[repr(C)]
pub(super) struct Word<I> {
    raw: u32,
    index: marker::PhantomData<fn(I) -> I>,
}

#[repr(C)]
pub(super) struct Slot<I> {
    raw: u32,
    index: marker::PhantomData<fn(I) -> I>,
}

#[repr(transparent)]
pub(super) struct Link<I>(cell::Cell<Slot<I>>);

pub(super) struct Round<I> {
    pub(super) chain: ends::Cell<Slot<I>>,
    through: cell::Cell<Slot<I>>,
    dirty: cell::Cell<bool>,
}

impl<I> Copy for Word<I> {}

impl<I> Clone for Word<I> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<I> Copy for Slot<I> {}

impl<I> Clone for Slot<I> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<I> PartialEq for Word<I> {
    fn eq(&self, other: &Self) -> bool {
        self.raw == other.raw
    }
}
impl<I> Eq for Word<I> {}
impl<I> PartialEq for Slot<I> {
    fn eq(&self, other: &Self) -> bool {
        self.raw == other.raw
    }
}
impl<I> Eq for Slot<I> {}

// SAFETY: END decodes only to None; every present word round-trips unchanged.
unsafe impl<I> depot::raw::Link for Slot<I> {
    type Item = Word<I>;
    const NONE: Self = Self::new(END);

    fn item(self) -> Option<Self::Item> {
        (self.raw != END).then_some(Word {
            raw: self.raw,
            index: marker::PhantomData,
        })
    }

    unsafe fn some(item: Self::Item) -> Self {
        Self::from_word(item)
    }
}

impl<I: depot::raw::Compact> Word<I> {
    fn new(index: I) -> Self {
        const { assert!(I::MAX < END, "bound") };
        Self {
            raw: index.into_raw(),
            index: marker::PhantomData,
        }
    }

    fn index(self) -> I {
        // SAFETY: Word retains the exact encoding produced by this compact domain.
        unsafe { I::from_raw(self.raw) }
    }
}

impl<I> Slot<I> {
    const NONE: Self = Self::new(END);
    const VACANT: Self = Self::new(VACANT);

    const fn new(raw: u32) -> Self {
        Self {
            raw,
            index: marker::PhantomData,
        }
    }

    const fn from_word(word: Word<I>) -> Self {
        Self::new(word.raw)
    }
}

impl<I> Link<I> {
    pub(super) const fn new() -> Self {
        Self(cell::Cell::new(Slot::VACANT))
    }

    pub(super) fn is_linked(&self) -> bool {
        self.0.get().raw != VACANT
    }

    fn begin(&self) {
        self.0.set(Slot::new(END));
    }

    fn append(&self, word: Word<I>) {
        self.0.set(Slot::from_word(word));
    }

    fn take(&self) -> Slot<I> {
        self.0.replace(Slot::VACANT)
    }
}

impl<I> Round<I> {
    pub(super) const fn new() -> Self {
        Self {
            chain: ends::Cell::empty(),
            through: cell::Cell::new(Slot::NONE),
            dirty: cell::Cell::new(false),
        }
    }

    pub(super) fn refund(&self) {
        if !self.chain.is_empty() {
            self.dirty.set(true);
        }
    }

    pub(super) fn has_pending(&self) -> bool {
        self.through.get() != Slot::NONE || self.dirty.get()
    }
}

impl<I: depot::raw::Compact> Round<I> {
    /// Advances one fair round over `domain`, the chain this round tracks.
    ///
    /// Both endpoints and links are read through `domain`, so a mispaired round
    /// can only skew the walk order, never detach a foreign link.
    pub(super) fn advance<D: Domain<I> + ?Sized>(&self, domain: &D) -> Option<I> {
        let chain = domain.chain();
        if self.through.get() == Slot::NONE {
            if !self.dirty.replace(false) {
                return None;
            }
            self.through
                .set(chain.back().map_or(Slot::NONE, Slot::from_word));
        }
        let front = chain.head()?;
        if Slot::from_word(front) == self.through.get() {
            self.through.set(Slot::NONE);
        }
        let index = front.index();
        unsafe { depot::raw::EndsPop::advance(chain, domain.link(index).take()) };
        Some(index)
    }
}

fn push<I: depot::raw::Compact, D: Domain<I> + ?Sized>(domain: &D, index: I) {
    let word = Word::new(index);
    let chain = domain.chain();
    let previous = chain.back();
    if let Some(previous) = previous {
        domain.link(previous.index()).append(word);
    }
    ends::Cell::push_back(unsafe { depot::raw::Proof::new((chain, word, previous)) });
}

const _: [(); size_of::<Queue>()] = [(); 2 * size_of::<u32>()];
const _: [(); size_of::<Link<()>>()] = [(); size_of::<u32>()];
const _: [(); size_of::<ends::Cell<Slot<()>>>()] = [(); 2 * size_of::<u32>()];
const _: [(); size_of::<Round<()>>()] = [(); 4 * size_of::<u32>()];

pub(super) struct Edges<T> {
    count: mem::raw::Count,
    saved: cell::Cell<T>,
}

// SAFETY: the operations on this resident domain all use its own embedded count.
unsafe impl<T> mem::raw::Edge for Edges<T> {
    fn count(&self) -> &mem::raw::Count {
        &self.count
    }
}

impl<T> Edges<T> {
    pub(super) const fn new(saved: T) -> Self {
        Self {
            count: mem::raw::Count::empty(),
            saved: cell::Cell::new(saved),
        }
    }

    pub(super) fn is_active(&self) -> bool {
        !mem::raw::Edge::is_empty(self)
    }

    pub(super) fn try_hold(&self) -> Result<(), rc::Error> {
        if self.is_active() {
            // SAFETY: this local domain stays nonempty until the hold completes.
            unsafe { mem::raw::Edge::try_retain(self) }
        } else {
            // SAFETY: publication follows exclusive admission of its first edge.
            unsafe { mem::raw::Edge::activate(self) };
            Ok(())
        }
    }

    pub(super) fn release(&self) -> rc::Release {
        // SAFETY: the matching value, byte, or lease owner consumes one live edge.
        unsafe { mem::raw::Edge::release(self) }
    }
}

impl Edges<Option<amounts::Units<true>>> {
    pub(super) fn try_retain(&self) -> Result<(), rc::Error> {
        // SAFETY: the byte owner's borrow keeps its edge live during cloning.
        unsafe { mem::raw::Edge::try_retain(self) }
    }
}

impl<const BYTES: bool> Edges<Option<amounts::Units<BYTES>>> {
    pub(super) fn take_last(&self) -> Option<amounts::Units<BYTES>> {
        if self.release() != rc::Release::Last {
            return None;
        }
        self.saved.take()
    }

    pub(super) fn add(&self, amount: amounts::Units<BYTES>) {
        let previous = self.saved.get().map_or(0, |saved| saved.0.get());
        let total = previous.wrapping_add(amount.0.get());
        self.saved.set(NonZero::new(total).map(amounts::Units));
    }
}

const _: [(); size_of::<Edges<()>>()] = [(); size_of::<u32>()];
const _: [(); size_of::<Edges<Option<amounts::Units<false>>>>()] = [(); 2 * size_of::<usize>()];
const _: [(); size_of::<Edges<Option<amounts::Units<true>>>>()] = [(); 2 * size_of::<usize>()];
