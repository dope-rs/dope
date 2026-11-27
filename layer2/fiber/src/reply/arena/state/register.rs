use std::{mem::MaybeUninit, num::NonZero, ops::ControlFlow, ptr};

use o3::{
    base::cell::region,
    depot::{
        self,
        arena::{linked::fifo::ends, slab},
        array::init,
        capacity,
        index::Initialized,
    },
    mem::{raw::Amount, slot},
};

use crate::reply::{
    self,
    arena::state,
    layout, recv,
    recv::attach,
    retain::{
        grant::{self, entries},
        pool,
    },
    usage::Footprint,
};

impl<'s, 'd, D: Footprint, E, K> reply::Lane<'s, 'd, D, E, K> {
    pub fn register(
        self,
        token: &mut region::Token<region::Identity<'d>>,
        accept: recv::Accepted,
        tag: K,
    ) -> Result<recv::Registration<'s, 'd, D, E, K>, attach::Error> {
        let mut storage = MaybeUninit::uninit();
        let (commands, mut terminal, plan) = self.reserve::<0>(&mut storage)?;
        drop(commands);
        let mut output = MaybeUninit::uninit();
        let registered = unsafe {
            self.prepare(&mut terminal, accept).write(Some(tag));
            self.append(&mut output, terminal, plan, token, &[], None)
        };
        Ok(registered.into_inner())
    }
}

pub(super) type Vacant<'a, 'd, E, K> =
    slab::Vacant<slab::entries::Pending<'a, state::Entry<'d, E, K>>, state::EntryTag, false>;

impl<'s, 'd, D: Footprint, E, K> reply::Lane<'s, 'd, D, E, K> {
    pub fn reserve<'a, const N: usize>(
        self,
        storage: &'a mut MaybeUninit<[Vacant<'a, 'd, E, K>; N]>,
    ) -> Result<
        (
            init::Guard<'a, Vacant<'a, 'd, E, K>, N, true, init::Full>,
            Vacant<'a, 'd, E, K>,
            pool::Registration<N>,
        ),
        attach::Error,
    >
    where
        's: 'a,
    {
        let request = entries::Group::<N>::VALUE;
        let slots = &self.arena.slots;
        if N != 0 {
            let needed = NonZero::<usize>::MIN.saturating_add(N);
            let capacity = grant::Plan::<1>::entry_limit(slots.capacity(), self.arena.lanes);
            if needed.get() > capacity {
                return Err(attach::Error::Oversized {
                    requested: needed,
                    capacity: layout::Entries::new(capacity),
                });
            }
            if needed.get() > slots.remaining().get() {
                return Err(attach::Error::IdentityExhausted);
            }
        }
        let full = attach::Error::Full {
            len: slots.len(),
            capacity: layout::Entries::new(slots.capacity()),
        };
        let terminal = unsafe { slots.reserve() }.map_err(|cause| match cause {
            slab::Vacancy::Full => full,
            slab::Vacancy::IdentityExhausted if N == 0 => attach::Error::IdentityExhausted,
            slab::Vacancy::IdentityExhausted => full,
        })?;
        let mut commands = init::Guard::<_, N, true>::new(storage);
        let commands = loop {
            match commands.next() {
                ControlFlow::Break(full) => break full,
                ControlFlow::Continue(next) => {
                    let vacant = unsafe { slots.reserve() }.map_err(|_| full)?;
                    commands = next.insert(vacant);
                }
            }
        };
        let plan =
            pool::Registration::try_new(pool::Lane::new(self), request).map_err(|cause| {
                attach::Error::Capacity {
                    lane: self.index,
                    cause,
                }
            })?;
        Ok((commands, terminal, plan))
    }

    /// # Safety
    /// Prepare each unchanged admitted vacancy exactly once and complete the same
    /// N+1 installation before any failure, suspension or request observation.
    pub unsafe fn prepare<'a, 'v>(
        self,
        vacant: &'v mut Vacant<'a, 'd, E, K>,
        accept: recv::Accepted,
    ) -> &'v mut MaybeUninit<Option<K>>
    where
        's: 'a,
    {
        let entry = vacant.uninit().as_mut_ptr();
        // SAFETY: this unchanged vacancy owns all disjoint Entry fields; only tag remains.
        unsafe {
            ptr::addr_of_mut!((*entry).state).write(reply::State {
                end: reply::slot::End::Open,
                owner: pool::Owner {
                    data: ends::Exclusive::empty(),
                    acceptance: Some(accept),
                    sum: grant::payload::raw::Sum::new(),
                },
            });
            ptr::addr_of_mut!((*entry).member.next).write(None);
            ptr::addr_of_mut!((*entry).signal).write(state::Signal::new());
            &mut *ptr::addr_of_mut!((*entry).member.tag).cast::<MaybeUninit<Option<K>>>()
        }
    }

    /// # Safety
    /// This is one original command of this lane's unchanged admitted group.
    /// Its prepared tag is Some(K), and previous is the preceding command's next field.
    pub unsafe fn install<'a, 'out, const N: usize>(
        self,
        output: &'out mut MaybeUninit<recv::Registration<'s, 'd, D, E, K>>,
        vacant: Vacant<'a, 'd, E, K>,
        _plan: &pool::Registration<N>,
        previous: &mut Option<&'a mut Option<state::EntryKey>>,
    ) -> slot::Occupied<'out, recv::Registration<'s, 'd, D, E, K>>
    where
        's: 'a,
    {
        let (key, entry) = unsafe { self.arena.backing.resources.bind(self.index, vacant) };
        if let Some(previous) = previous.as_mut() {
            **previous = Some(key);
        }
        *previous = Some(&mut entry.member.next);
        slot::Vacant::new(output).insert(recv::Registration { lane: self, key })
    }

    /// # Safety
    /// These are the original N installed commands and prepared terminal of this plan.
    /// The terminal tag is Some(K); all field loans except previous have ended.
    /// Previous is the last command's next field, or None for N=0.
    pub unsafe fn append<'a, 'out, const N: usize>(
        self,
        output: &'out mut MaybeUninit<recv::Registration<'s, 'd, D, E, K>>,
        terminal: Vacant<'a, 'd, E, K>,
        plan: pool::Registration<N>,
        token: &mut region::Token<region::Identity<'d>>,
        commands: &[recv::Registration<'s, 'd, D, E, K>; N],
        previous: Option<&'a mut Option<state::EntryKey>>,
    ) -> slot::Occupied<'out, recv::Registration<'s, 'd, D, E, K>>
    where
        's: 'a,
    {
        let (last, _) = unsafe { self.arena.backing.resources.bind(self.index, terminal) };
        if N != 0
            && let Some(previous) = previous
        {
            *previous = Some(last);
        }
        let registered = slot::Vacant::new(output).insert(recv::Registration {
            lane: self,
            key: last,
        });
        let first = match commands.first() {
            Some(command) => command.key,
            None => last,
        };
        let order = token.borrow_mut(&self.arena.order);
        let capacity = pool::Lane::new(self);
        if !capacity.has_reserve() {
            order.remove::<1>(capacity.index().into());
        }
        let lane = order.route(self.index);
        let previous = lane.ends.back();
        if let Some(previous) = previous {
            let live = unsafe {
                depot::raw::Proof::<_, Initialized<state::order::Queues>>::new((
                    &self.arena.slots,
                    previous.index().into(),
                ))
            };
            let entry = slab::Store::value_ptr(live);
            unsafe { (*entry).member.next = Some(first) };
        }
        ends::Cell::append(unsafe {
            depot::raw::Proof::new((&lane.ends, Some(first), Some(last), previous))
        });
        lane.depth.0 = capacity::Count::new(lane.depth.0.raw() + plan.amount.get()[0] as u32);
        registered
    }
}
