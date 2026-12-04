use crate::reply::{
    self, recv,
    retain::{grant::payload, pool},
    usage::amount,
};
use o3::{
    base::cell::region,
    depot::arena::{
        linked::fifo::ends,
        slab::{self, entries::Exclusive},
    },
    mem::slot,
};
use std::{array, mem::MaybeUninit, ptr};

type Vacancy<'a, 'd, E, K, const KINDS: usize> = slab::raw::Vacant<
    'a,
    reply::raw::Entry<'d, E, K, KINDS>,
    reply::raw::EntryTag,
    { u32::MAX },
    Exclusive,
    1,
    false,
>;

pub struct Members<I, const N: usize>(pub(in crate::reply) I);

impl<I: Iterator, const N: usize> IntoIterator for Members<I, N> {
    type Item = I::Item;
    type IntoIter = I;

    fn into_iter(self) -> I {
        self.0
    }
}

impl<T, const N: usize> From<[T; N]> for Members<array::IntoIter<T, N>, N> {
    fn from(values: [T; N]) -> Self {
        Self(values.into_iter())
    }
}

impl<const N: usize> Members<(), N> {
    /// Builds each command tag by position, from last to first.
    pub fn indexed<S: Copy, K: From<(S, usize)>>(
        source: S,
    ) -> Members<impl DoubleEndedIterator<Item = K>, N> {
        Members((0..N).map(move |position| K::from((source, position))))
    }
}

pub struct Reserved<'a, 's, 'd, L, E, K, const KINDS: usize, const N: usize> {
    pub(in crate::reply) lane: L,
    pub(in crate::reply) token: &'a mut region::Token<region::Identity<'d>>,
    pub(in crate::reply) terminal: Vacancy<'s, 'd, E, K, KINDS>,
    pub(in crate::reply) credit: pool::Registration<'s, 'd, N>,
}

impl<'a, 's, 'd, D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize, const N: usize>
    Reserved<'a, 's, 'd, reply::raw::Lane<'s, 'd, D, A, E, K, ONE, KINDS>, E, K, KINDS, N>
{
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
            lane,
            token,
            terminal: last,
            credit,
        } = self;
        let count = credit.commit();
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
        ptr::addr_of_mut!((*entry).state.owner.sum).write(payload::raw::Sum::new());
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

/// One original lane and its exclusive admission loan.
#[must_use = "admission must be consumed"]
pub struct Admitted<L, T> {
    pub(in crate::reply) lane: L,
    pub(in crate::reply) token: T,
}

impl<'l, 's, 'd, D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize>
    Admitted<
        reply::raw::Lane<'s, 'd, D, A, E, K, ONE, KINDS>,
        &'l mut region::Token<region::Identity<'d>>,
    >
{
    pub fn register(
        self,
        accept: [recv::Accepted; KINDS],
        tag: K,
    ) -> reply::raw::Receiver<&'s reply::raw::Arena<'d, D, A, E, K, ONE, KINDS>> {
        let Admitted { lane, token } = self;
        // SAFETY: this admission owns the original free position and its lane's reserve.
        let group = unsafe {
            Reserved {
                lane,
                token,
                terminal: slab::raw::Vacant::claim(&lane.arena.slots),
                credit: pool::Registration::admit(pool::Lane::new(lane)),
            }
        };
        group
            .publish(
                &mut MaybeUninit::uninit(),
                ([].into(), accept),
                (tag, accept),
            )
            .into_inner()
    }
}
