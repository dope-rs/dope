use crate::reply;
use crate::reply::retain::grant::{Plan, amounts, entries};
use crate::reply::retain::pool::sealed::{Core, Key, Resident};
use crate::reply::retain::pool::wake::Wake;
use crate::reply::{
    Length, layout,
    recv::{attach, groups},
    retain,
    usage::amount,
};
use o3::alloc;
use o3::alloc::{array, tail};
use o3::depot::arena::linked::fifo::ends;
use o3::depot::{self, queue::links};
use o3::mem::{self, credit::fair, rc};
use std::cell;
use std::mem::size_of;
use std::num::NonZero;
use std::ops;
const END: Slot = Slot(u32::MAX - 1);
const VACANT: u32 = u32::MAX;

struct Row<'region> {
    wake: Wake<'region>,
    held: retain::raw::Counts,
    hooks: [links::Hook; 2],
}

pub(in crate::reply) struct Accounts<'region> {
    slots: array::raw::Block<Row<'region>, NonZero<u32>, retain::raw::Pools>,
    entries: cell::Cell<u32>,
    pub(super) chains: [Round; 3],
    heads: [links::raw::Cycle; 2],
}

impl<'region> Accounts<'region> {
    pub(super) fn try_new<const ONE: bool>(
        layout: layout::Layout<ONE>,
    ) -> Result<Self, alloc::Error> {
        let pools = retain::raw::Pools::new(layout.admission(), layout.payload());
        let mut fill =
            array::raw::Fill::new(array::raw::Block::try_new(layout.lane_count(), pools)?);
        let slots = loop {
            fill = match fill.next() {
                ops::ControlFlow::Continue(vacant) => {
                    let position = vacant.index();
                    let index = NonZero::<u32>::MIN.saturating_add(position as u32).into();
                    vacant.insert(Row {
                        wake: Wake::new(),
                        held: retain::raw::Counts::new([0], [0; 3]),
                        hooks: [index; 2].map(links::Hook::new),
                    })
                }
                ops::ControlFlow::Break(block) => break block,
            };
        };
        Ok(Self {
            slots,
            heads: [const { links::raw::Cycle::new() }; 2],
            entries: cell::Cell::new(0),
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

    fn link(&self, part: fair::Axis<3>, lane: reply::raw::LaneIndex) -> &Link {
        // SAFETY: Axis<3> selects one of the three links in this lane.
        unsafe { self.wake(lane).links.get_unchecked(part.index()) }
    }

    pub(super) fn queue(&self, part: fair::Axis<3>, lane: reply::raw::LaneIndex) {
        let link = self.link(part, lane);
        if link.0.get() != VACANT {
            return;
        }
        link.0.set(END.0);
        let chain = &self.chains[part.index()].chain;
        let previous = chain.back();
        if let Some(tail) = previous {
            self.link(part, tail)
                .0
                .set(depot::raw::Compact::into_raw(lane));
        }
        // SAFETY: the vacant link and the saved tail belong to this exact axis.
        ends::Cell::push_back(unsafe { depot::raw::Proof::new((chain, lane, previous)) });
    }

    pub(super) fn advance(&self, part: fair::Axis<3>) -> Option<reply::raw::LaneIndex> {
        let round = &self.chains[part.index()];
        if round.through.get() == END {
            if !round.dirty.get() {
                return None;
            }
            round.dirty.set(false);
            round
                .through
                .set(round.chain.back().map_or(END, Slot::from));
        }
        let front = round.chain.head()?;
        if Slot::from(front) == round.through.get() {
            round.through.set(END);
        }
        let next = self.link(part, front).0.replace(VACANT);
        // SAFETY: the live front's successor on this axis is END or a lane in this array.
        unsafe { depot::raw::EndsPop::advance(&round.chain, Slot(next)) };
        Some(front)
    }

    pub(in crate::reply) fn shared_slots(&self) -> [usize; 1] {
        self.slots.state().shared()
    }

    pub(in crate::reply) fn used_entries(&self) -> Length {
        Length::new(self.entries.get() as usize)
    }

    /// # Safety
    /// The lane owns each selected charge being returned.
    pub(in crate::reply) unsafe fn refund<
        A: mem::raw::Amount<3, usize>,
        const N: usize,
        const PAYLOAD: bool,
        const ENTRIES: bool,
    >(
        &self,
        lane: reply::raw::LaneIndex,
        amount: A,
    ) {
        let row = self.row(lane);
        let state = self.slots.state().state(&row.held);
        if PAYLOAD {
            unsafe { state.release(amount) };
            let units = amount.get();
            for axis in A::AXES {
                let round = &self.chains[axis];
                if units[axis] != 0 && !round.chain.is_empty() {
                    round.dirty.set(true);
                }
            }
        }
        if ENTRIES {
            let index = links::Index::from(lane);
            let amount = entries::Group::<N>::VALUE;
            let left = unsafe { state.give_entries(amount) };
            self.entries.set(self.entries.get() - amount.get() as u32);
            if left < Plan::<1>::RESERVE[0] && index.is_linked(&row.hooks[0]) {
                // SAFETY: returning the last charge vacates the protected hook.
                unsafe {
                    self.heads[1].push::<1>(self, links::raw::Detached::new(&row.hooks[1], index))
                };
            }
        }
    }

    pub(in crate::reply) fn enter<const N: usize>(
        &self,
        lane: reply::raw::LaneIndex,
        amount: entries::Group<N>,
    ) {
        self.row(lane).unlink::<1>(self, lane.into());
        self.entries.set(self.entries.get() + amount.get() as u32);
    }

    pub(in crate::reply) fn activate(&self, lane: reply::raw::LaneIndex) {
        let row = self.row(lane);
        let index = links::Index::from(lane);
        if index.is_linked(&row.hooks[0]) {
            return;
        }
        // SAFETY: this newly active lane was absent from both rings.
        unsafe {
            self.heads[0].push::<0>(self, links::raw::Detached::new(&row.hooks[0], index));
            if row.held.has_reserve() {
                self.heads[1].push::<1>(self, links::raw::Detached::new(&row.hooks[1], index));
            }
        }
    }

    pub(in crate::reply) fn deactivate(&self, lane: reply::raw::LaneIndex) {
        let row = self.row(lane);
        let index = links::Index::from(lane);
        row.unlink::<0>(self, index);
        row.unlink::<1>(self, index);
    }

    pub(in crate::reply) fn next<const N: usize>(
        &self,
        stop: Option<reply::raw::LaneIndex>,
    ) -> Option<reply::raw::LaneIndex> {
        let head = self.heads[N].first()?;
        let index = lane(head);
        if stop == Some(index) {
            return None;
        }
        // SAFETY: only this exact hook family enters the reciprocal ring.
        unsafe { self.heads[N].advance::<N>(self, head) };
        Some(index)
    }
}

/// # Safety
/// The issuer holds this lane's exclusive admission. A scalar already owns its vacancy.
pub(in crate::reply) unsafe fn try_charge_group<
    'd,
    D,
    A: amount::Amount,
    E,
    K,
    const ONE: bool,
    const KINDS: usize,
    const N: usize,
>(
    group: &reply::raw::Group<reply::raw::Lane<'_, 'd, D, A, E, K, ONE, KINDS>, N>,
    _issue: &groups::raw::Issuer<'_, 'd>,
) -> Result<(), attach::Error> {
    let lane = group.0;
    let accounts = &lane.arena.backing.resources.lanes().credits;
    let amount = entries::Group::<N>::VALUE;
    let slots = &lane.arena.slots;
    let limit = if N == 0 {
        usize::MAX
    } else {
        let Some(limit) = slots.remaining().get().checked_sub(amount.get()) else {
            return Err(attach::Error::IdentityExhausted);
        };
        limit
    };
    let used = accounts.entries.get();
    if used as usize > limit {
        return Err(attach::Error::full(slots));
    }
    let row = accounts.row(lane.index);
    accounts
        .slots
        .state()
        .state(&row.held)
        .entries::<true, N>(amount)
        .map_err(|cause| attach::Error::entries(lane.index, cause))?;
    row.unlink::<1>(accounts, lane.index.into());
    accounts.entries.set(used + amount.get() as u32);
    Ok(())
}

fn lane(index: links::Index) -> reply::raw::LaneIndex {
    // SAFETY: every member was initialized within this layout's lane domain.
    unsafe { depot::raw::Compact::from_raw(index.raw()) }
}

// SAFETY: each indexed lane retains two stable, disjoint hook families.
unsafe impl<const N: usize> depot::raw::Hooks<N> for Accounts<'_> {
    unsafe fn hook_raw(&self, index: links::Index) -> &links::Hook {
        const { assert!(N < 2) };
        &self.row(lane(index)).hooks[N]
    }
}

impl Row<'_> {
    fn unlink<const N: usize>(&self, owner: &Accounts<'_>, index: links::Index) {
        if index.is_linked(&self.hooks[N]) {
            // SAFETY: membership belongs exclusively to this hook family's ring.
            unsafe { owner.heads[N].unlink::<false, N>(owner, index) };
        }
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

    // SAFETY: this queue belongs to the supplied view and links only its entries.
    pub(super) unsafe fn pop<'a, 'region>(
        &self,
        view: tail::raw::View<'a, Core<'region>, Resident, NonZero<u32>>,
    ) -> Option<(reply::raw::Index, Key<'a, 'region>)> {
        let front = self.0.head()?;
        let index: reply::raw::Index = unsafe { depot::raw::Compact::from_raw(front) };
        let key = unsafe { Key::new(view, index) };
        unsafe { depot::raw::EndsPop::advance(&self.0, key.state().next.get()) };
        Some((index, key))
    }
}

#[repr(transparent)]
#[derive(Clone, Copy, Eq, PartialEq)]
struct Slot(u32);

impl From<reply::raw::LaneIndex> for Slot {
    fn from(lane: reply::raw::LaneIndex) -> Self {
        Self(depot::raw::Compact::into_raw(lane))
    }
}

// SAFETY: a stored successor is END or the unchanged encoding of a live lane.
unsafe impl depot::raw::Link for Slot {
    type Item = reply::raw::LaneIndex;
    const NONE: Self = END;

    fn item(self) -> Option<Self::Item> {
        if self == END {
            return None;
        }
        // SAFETY: VACANT is confined to detached row links, outside the chain.
        Some(unsafe { depot::raw::Compact::from_raw(self.0) })
    }

    fn some(item: Self::Item) -> Self {
        Self::from(item)
    }
}

#[repr(transparent)]
pub(super) struct Link(cell::Cell<u32>);

impl Link {
    pub(super) const fn new() -> Self {
        Self(cell::Cell::new(VACANT))
    }
}

pub(super) struct Round {
    chain: ends::Cell<Slot>,
    through: cell::Cell<Slot>,
    dirty: cell::Cell<bool>,
}

impl Round {
    const fn new() -> Self {
        Self {
            chain: ends::Cell::empty(),
            through: cell::Cell::new(END),
            dirty: cell::Cell::new(false),
        }
    }

    pub(super) fn has_pending(&self) -> bool {
        self.through.get() != END || self.dirty.get()
    }
}

const _: () = assert!(<reply::raw::LaneIndex as depot::raw::Compact>::MAX < END.0);
const _: [(); size_of::<Queue>()] = [(); 2 * size_of::<u32>()];
const _: [(); size_of::<Link>()] = [(); size_of::<u32>()];
const _: [(); size_of::<ends::Cell<Slot>>()] = [(); 2 * size_of::<u32>()];
const _: [(); size_of::<Round>()] = [(); 4 * size_of::<u32>()];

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

    /// # Safety
    /// FIRST requires the sole admission of an empty edge domain.
    pub(super) unsafe fn try_hold<const FIRST: bool>(&self) -> Result<(), rc::Error> {
        if !FIRST && self.is_active() {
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

    pub(super) fn add<const FIRST: bool>(&self, amount: amounts::Units<BYTES>) {
        let previous = if FIRST { None } else { self.saved.get() };
        let total = previous
            .map_or(0, |saved| saved.0.get())
            .wrapping_add(amount.0.get());
        self.saved.set(NonZero::new(total).map(amounts::Units));
    }
}

const _: [(); size_of::<Edges<()>>()] = [(); size_of::<u32>()];
const _: [(); size_of::<Edges<Option<amounts::Units<false>>>>()] = [(); 2 * size_of::<usize>()];
const _: [(); size_of::<Edges<Option<amounts::Units<true>>>>()] = [(); 2 * size_of::<usize>()];
