use crate::reply::{
    self,
    recv::{self, groups::Members},
    retain::{grant::entries, pool},
    usage::amount,
};
use o3::{
    base::cell::region,
    depot::arena::{
        linked::fifo::ends,
        slab::{self, entries::Exclusive},
    },
    mem::{self, lease, slot},
};
use std::{mem::MaybeUninit, ptr};

type Vacancy<'a, 'd, E, K, const KINDS: usize> = slab::raw::Vacant<
    'a,
    reply::raw::Entry<'d, E, K, KINDS>,
    reply::raw::EntryTag,
    { u32::MAX },
    Exclusive,
    1,
    false,
>;

/// One original lane and its exclusive admission loan.
#[must_use = "admission must be consumed"]
pub struct Admitted<L, T> {
    pub(in crate::reply) lane: L,
    pub(in crate::reply) token: T,
}

struct Refund<L, const N: usize>(L);

pub struct Reserved<
    'a,
    's,
    'd,
    D,
    A: amount::Amount,
    E,
    K,
    const ONE: bool,
    const KINDS: usize,
    const N: usize,
> {
    token: &'a mut region::Token<region::Identity<'d>>,
    terminal: Vacancy<'s, 'd, E, K, KINDS>,
    credit: mem::Lease<Refund<reply::raw::Lane<'s, 'd, D, A, E, K, ONE, KINDS>, N>, lease::Open>,
}

impl<D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize, const N: usize> mem::Return
    for Refund<reply::raw::Lane<'_, '_, D, A, E, K, ONE, KINDS>, N>
{
    type Item = entries::Group<N>;

    fn return_item(self, count: Self::Item) {
        let lane = self.0;
        let accounts = &lane.arena.backing.resources.lanes().credits;
        // SAFETY: dropping the reservation returns exactly this unchanged lane's group once.
        unsafe { accounts.release(accounts.state(lane.index), count) };
        pool::Lane::new(lane).wake();
    }
}

impl<'a, 's, 'd, D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize, const N: usize>
    Reserved<'a, 's, 'd, D, A, E, K, ONE, KINDS, N>
{
    /// # Safety
    /// The lane owns N + 1 charged entries and the exclusive token keeps their vacancies available.
    pub(in crate::reply) unsafe fn charged(
        lane: reply::raw::Lane<'s, 'd, D, A, E, K, ONE, KINDS>,
        token: &'a mut region::Token<region::Identity<'d>>,
        terminal: Vacancy<'s, 'd, E, K, KINDS>,
    ) -> Self {
        let count = entries::Group::<N>::VALUE;
        lane.arena.backing.resources.lanes().credits.enter(count);
        Self {
            token,
            terminal,
            credit: mem::Lease::open(Refund(lane), count),
        }
    }

    pub fn publish<'o, I: DoubleEndedIterator<Item = K>>(
        self,
        output: &'o mut MaybeUninit<
            reply::raw::Receiver<&'s reply::raw::Arena<'d, D, A, E, K, ONE, KINDS>, N>,
        >,
        commands: (Members<I, N>, [recv::Accepted; KINDS]),
        terminal: (K, [recv::Accepted; KINDS]),
    ) -> slot::Occupied<
        'o,
        reply::raw::Receiver<&'s reply::raw::Arena<'d, D, A, E, K, ONE, KINDS>, N>,
    > {
        let Self {
            token,
            terminal: last,
            credit,
        } = self;
        let (Refund(lane), count) = credit.into_parts();
        let place = output.as_mut_ptr();
        // SAFETY: this exclusive output contains precisely N aligned command positions.
        let indices =
            unsafe { &mut *ptr::addr_of_mut!((*place).commands).cast::<[MaybeUninit<_>; N]>() };
        let (Members(tags), accept) = commands;
        let pool = &lane.arena.backing.resources;
        let last = install(last, pool, lane.index, terminal, None);
        let mut first = last;
        for (tag, index) in tags.rev().zip(indices.iter_mut().rev()) {
            // SAFETY: the exclusive loan and committed N+1 credits retain every unclaimed position.
            let vacant = unsafe { slab::raw::Vacant::claim(&lane.arena.slots) };
            first = install(vacant, pool, lane.index, (tag, accept), Some(first));
            index.write(first.index());
        }
        lane.append(token, first, last, count);
        // SAFETY: the private Members constructors yield exactly N items and every other field is initialized here.
        unsafe {
            ptr::addr_of_mut!((*place).terminal).write(last.index());
            ptr::addr_of_mut!((*place).arena).write(lane.arena);
            ptr::addr_of_mut!((*place).lane).write(lane.index);
            slot::raw::Vacant::new(output).assume_init()
        }
    }
}

fn install<'s, 'd, E, K, const KINDS: usize>(
    mut vacant: Vacancy<'s, 'd, E, K, KINDS>,
    pool: &'s pool::Storage<'d>,
    lane: reply::raw::LaneIndex,
    (tag, accept): (K, [recv::Accepted; KINDS]),
    next: Option<reply::raw::EntryKey>,
) -> reply::raw::EntryKey {
    let entry = vacant.uninit().as_mut_ptr();
    // SAFETY: the exclusive unissued vacancy contains all disjoint Entry fields.
    unsafe {
        ptr::addr_of_mut!((*entry).state.end).write(reply::raw::End::Open);
        ptr::addr_of_mut!((*entry).state.owner.data).write(ends::Exclusive::empty());
        ptr::addr_of_mut!((*entry).state.owner.sum).write(Default::default());
        ptr::addr_of_mut!((*entry).state.owner.acceptance).write(accept.map(Some));
        ptr::addr_of_mut!((*entry).member.tag).write(Some(tag));
        ptr::addr_of_mut!((*entry).member.next).write(next);
        ptr::addr_of_mut!((*entry).signal).write(reply::raw::Signal::new());
        let (key, _) = vacant.publish();
        let key = reply::raw::EntryKey::from_raw(key);
        pool.key(key.index()).bind(lane);
        key
    }
}

impl<'s, 'd, D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize>
    Admitted<
        reply::raw::Lane<'s, 'd, D, A, E, K, ONE, KINDS>,
        &mut region::Token<region::Identity<'d>>,
    >
{
    pub fn register(
        self,
        accept: [recv::Accepted; KINDS],
        tag: K,
    ) -> reply::raw::Receiver<&'s reply::raw::Arena<'d, D, A, E, K, ONE, KINDS>> {
        let Admitted { lane, token } = self;
        // SAFETY: this admission kept the vacancy and its lane's single entry credit available.
        let terminal = unsafe { slab::raw::Vacant::claim(&lane.arena.slots) };
        let accounts = &lane.arena.backing.resources.lanes().credits;
        unsafe { accounts.state(lane.index).admit() };
        // SAFETY: the entry just admitted is still exclusively reserved by this token.
        let group = unsafe { Reserved::charged(lane, token, terminal) };
        group
            .publish(
                &mut MaybeUninit::uninit(),
                ([].into(), accept),
                (tag, accept),
            )
            .into_inner()
    }
}
