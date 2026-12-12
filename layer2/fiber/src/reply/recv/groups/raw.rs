use crate::reply::{
    self,
    recv::{self, attach, groups::Members},
    retain::{grant::entries, pool},
    usage::amount,
};
use dope::core::driver::schedule::ready::wake::Waker;
use o3::{
    base::cell::region,
    depot::{
        self,
        arena::{
            linked::fifo::ends,
            slab::{self, entries::Exclusive},
        },
        capacity::Physical,
        queue::pool::fair,
    },
    mem::{self, credit::fair::Cause, lease, slot},
};
use std::{marker::PhantomData, mem::MaybeUninit, ptr};

type Vacancy<'a, 'd, E, K, const KINDS: usize> = slab::raw::Vacant<
    'a,
    reply::raw::Entry<'d, E, K, KINDS>,
    reply::raw::EntryTag,
    { u32::MAX },
    Exclusive,
    1,
    false,
>;

type Response<'s, 'd, D, A, E, K, const ONE: bool, const KINDS: usize, const N: usize = 0> =
    reply::raw::Receiver<&'s reply::raw::Arena<'d, D, A, E, K, ONE, KINDS>, N>;

type Issue<'a, 'd> = &'a mut region::Token<region::Identity<'d, 1>>;
type Granted<'a, 's, 'd, D, A, E, K, const ONE: bool, const KINDS: usize> =
    Registration<reply::raw::Lane<'s, 'd, D, A, E, K, ONE, KINDS>, Issuer<'a, 'd>>;
type Selected<'q, 'd, R, Q, S> = Result<Option<(R, fair::raw::Permit<'q, 'd, Q, S>)>, Cause<usize>>;

/// Exclusive permission to issue reply entries in this driver region.
pub struct Issuer<'a, 'd>(PhantomData<Issue<'a, 'd>>);

impl<'a, 'd> Issuer<'a, 'd> {
    pub(in crate::reply) fn new(_: Issue<'a, 'd>) -> Self {
        Self(PhantomData)
    }

    /// # Safety
    /// This original reply store has an admitted free slot.
    pub(in crate::reply) unsafe fn claim<'s, E, K, const KINDS: usize>(
        &mut self,
        slots: &'s slab::Store<reply::raw::Entry<'d, E, K, KINDS>, reply::raw::EntryTag>,
    ) -> Vacancy<'s, 'd, E, K, KINDS> {
        // SAFETY: the caller proved a vacancy and its unpublished key stays private.
        unsafe { slab::raw::Vacant::claim(slots) }
    }
}

/// The original arena or lane and the evidence retained for its registration.
#[must_use = "registration must be consumed"]
pub struct Registration<L, T, const APPROVED: bool = true> {
    owner: L,
    proof: T,
}

impl<L, T> Registration<L, T> {
    fn bind(owner: L, proof: T) -> Self {
        Self { owner, proof }
    }
}

impl<'a, 's, 'd, D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize>
    Registration<&'s reply::raw::Arena<'d, D, A, E, K, ONE, KINDS>, Issuer<'a, 'd>>
{
    pub fn try_new(
        arena: &'s reply::raw::Arena<'d, D, A, E, K, ONE, KINDS>,
        issue: Issue<'a, 'd>,
    ) -> Result<Self, slab::Vacancy> {
        arena.slots.try_ready()?;
        Ok(Self::bind(arena, Issuer::new(issue)))
    }

    pub fn probe(
        physical: depot::raw::Proof<(Self, reply::raw::LaneIndex), Physical>,
    ) -> Result<Granted<'a, 's, 'd, D, A, E, K, ONE, KINDS>, Self> {
        let (ready, index) = physical.into_inner();
        let lane = reply::raw::Lane {
            arena: ready.owner,
            index,
        };
        if !pool::Lane::new(lane).can_admit() {
            return Err(ready);
        }
        Ok(Registration::bind(lane, ready.proof))
    }

    /// Tries the fair request queues paired with the reply arena's full lane extent.
    pub fn select<'q, Q, S>(
        pair: depot::raw::Proof<(Self, &'q fair::Lanes<'d, Q, S>), Physical>,
    ) -> Selected<'q, 'd, Granted<'a, 's, 'd, D, A, E, K, ONE, KINDS>, Q, S> {
        let (ready, queues) = pair.into_inner();
        let credits = &ready.owner.backing.resources.lanes().credits;
        let shared = credits.shared_slots()[0] != 0;
        let mut first = None;
        let mut empty = Ok(None);
        while let Some(index) = if shared {
            credits.next::<0>(first)
        } else {
            credits.next::<1>(first)
        } {
            // SAFETY: the paired queues contain every lane selected from this arena.
            let binding = fair::raw::Binding::from_source(unsafe {
                depot::raw::Proof::new((queues, index.get()))
            });
            match binding.reserve() {
                Ok(slot) => {
                    let lane = reply::raw::Lane {
                        arena: ready.owner,
                        index,
                    };
                    return Ok(Some((Registration::bind(lane, ready.proof), slot)));
                }
                Err(cause) => {
                    first.get_or_insert(index);
                    empty = Err(cause);
                }
            }
        }
        empty
    }
}

type Charge<'a, 'd, A, const N: usize> = reply::raw::Group<Registration<A, Issuer<'a, 'd>>, N>;

pub struct Reserved<'a, 'd, A, const N: usize>(mem::Lease<Charge<'a, 'd, A, N>, lease::Open>)
where
    Charge<'a, 'd, A, N>: mem::Return;

impl<'s, 'd, D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize, const N: usize>
    mem::Return for Charge<'_, 'd, &'s reply::raw::Arena<'d, D, A, E, K, ONE, KINDS>, N>
{
    type Item = (
        reply::raw::LaneIndex,
        slab::raw::Detached<Vacancy<'s, 'd, E, K, KINDS>>,
    );

    fn return_item(self, (index, terminal): Self::Item) {
        let arena = self.0.owner;
        // SAFETY: this charge and its terminal came from the same private lease.
        drop(unsafe { terminal.attach(&arena.slots) });
        let accounts = &arena.backing.resources.lanes().credits;
        // SAFETY: dropping the reservation returns exactly this unchanged lane's group once.
        unsafe { accounts.refund::<_, N, false, true>(index, [0; 3]) };
        pool::Lane::new(reply::raw::Lane { arena, index }).wake();
    }
}

impl<'a, 's, 'd, D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize, const N: usize>
    Reserved<'a, 'd, &'s reply::raw::Arena<'d, D, A, E, K, ONE, KINDS>, N>
{
    pub(in crate::reply) fn try_new(
        group: &reply::raw::Group<reply::raw::Lane<'s, 'd, D, A, E, K, ONE, KINDS>, N>,
        issue: Issuer<'a, 'd>,
    ) -> Result<Self, attach::Error> {
        let lane = group.0;
        let slots = &lane.arena.slots;
        let terminal = if N == 0 {
            let vacant = unsafe { slab::raw::Vacant::try_reserve(slots) };
            Some(vacant.map_err(|cause| match cause {
                slab::Vacancy::IdentityExhausted => attach::Error::IdentityExhausted,
                slab::Vacancy::Full => attach::Error::full(slots),
            })?)
        } else {
            None
        };
        // SAFETY: the issuer owns this admission, including the scalar's reserved slot.
        unsafe { pool::raw::try_charge_group(group, &issue) }?;
        Ok(unsafe { Self::charged(lane, issue, terminal) })
    }

    /// # Safety
    /// The lane holds the entry charge and `issue` preserves every required vacancy.
    /// A supplied `terminal` is this lane's already reserved, unpublished slot.
    unsafe fn charged(
        lane: reply::raw::Lane<'s, 'd, D, A, E, K, ONE, KINDS>,
        mut issue: Issuer<'a, 'd>,
        terminal: Option<Vacancy<'s, 'd, E, K, KINDS>>,
    ) -> Self {
        let terminal = terminal.unwrap_or_else(|| unsafe { issue.claim(&lane.arena.slots) });
        let charge = reply::raw::Group(Registration::bind(lane.arena, issue));
        Self(mem::Lease::open(
            charge,
            (lane.index, slab::raw::Detached::new(terminal)),
        ))
    }

    pub fn publish<'o, I: DoubleEndedIterator<Item = K>>(
        self,
        token: &mut region::Token<region::Identity<'d>>,
        output: &'o mut MaybeUninit<Response<'s, 'd, D, A, E, K, ONE, KINDS, N>>,
        commands: (Members<I, N>, [recv::Accepted; KINDS]),
        terminal: (K, [recv::Accepted; KINDS], Option<Waker<'d>>),
    ) -> slot::Occupied<'o, Response<'s, 'd, D, A, E, K, ONE, KINDS, N>> {
        let (mut charge, (index, last)) = self.0.into_parts();
        let arena = charge.0.owner;
        // SAFETY: charged detached this terminal from the same arena retained by the lease.
        let last = unsafe { last.attach(&arena.slots) };
        let place = output.as_mut_ptr();
        // SAFETY: this exclusive output contains precisely N aligned command positions.
        let indices =
            unsafe { &mut *ptr::addr_of_mut!((*place).slots.1).cast::<[MaybeUninit<_>; N]>() };
        let (Members(tags), accept) = commands;
        let pool = &arena.backing.resources;
        let last = install(last, pool, index, terminal, None);
        let mut first = last;
        for (tag, command) in tags.rev().zip(indices.iter_mut().rev()) {
            // SAFETY: the exclusive loan and committed N+1 credits retain every unclaimed position.
            let vacant = unsafe { charge.0.proof.claim(&arena.slots) };
            first = install(vacant, pool, index, (tag, accept, None), Some(first));
            command.write(first.index());
        }
        reply::raw::Lane { arena, index }.append(token, first, last, entries::Group::<N>::VALUE);
        // SAFETY: the private Members constructors yield exactly N items and every other field is initialized here.
        unsafe {
            ptr::addr_of_mut!((*place).slots.0).write(last.index());
            ptr::addr_of_mut!((*place).arena).write(arena);
            ptr::addr_of_mut!((*place).lane).write(index);
            slot::raw::Init::assume_init(slot::Vacant::new(output))
        }
    }
}

fn install<'s, 'd, E, K, const KINDS: usize>(
    mut vacant: Vacancy<'s, 'd, E, K, KINDS>,
    pool: &'s pool::Storage<'d>,
    lane: reply::raw::LaneIndex,
    (tag, accept, wake): (K, [recv::Accepted; KINDS], Option<Waker<'d>>),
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
        ptr::addr_of_mut!((*entry).signal).write(reply::raw::Signal::new(wake));
        let (key, _) = vacant.publish();
        let key = reply::raw::EntryKey::from_raw(key);
        pool.key(key.index()).bind(lane);
        key
    }
}

impl<'a, 's, 'd, D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize>
    Registration<reply::raw::Lane<'s, 'd, D, A, E, K, ONE, KINDS>, Issuer<'a, 'd>>
{
    pub fn cancel(
        self,
    ) -> Registration<&'s reply::raw::Arena<'d, D, A, E, K, ONE, KINDS>, Issuer<'a, 'd>> {
        Registration::bind(self.owner.arena, self.proof)
    }

    pub fn register(
        self,
        token: &mut region::Token<region::Identity<'d>>,
        accept: [recv::Accepted; KINDS],
        terminal: (K, Option<Waker<'d>>),
    ) -> Response<'s, 'd, D, A, E, K, ONE, KINDS> {
        let Registration { owner: lane, proof } = self;
        let accounts = &lane.arena.backing.resources.lanes().credits;
        // SAFETY: this registration preserves both the vacancy and its lane's credit.
        unsafe { accounts.state(lane.index).admit() };
        accounts.enter(lane.index, entries::Group::<0>::VALUE);
        unsafe { Reserved::charged(lane, proof, None) }.register(token, accept, terminal)
    }
}

impl<'a, 'd, L> Registration<L, Issuer<'a, 'd>, false> {
    pub fn new(owner: L, issue: Issue<'a, 'd>) -> Self {
        Self {
            owner,
            proof: Issuer::new(issue),
        }
    }
}

impl<
    'a,
    's,
    'd,
    D,
    A: amount::Amount,
    E,
    K,
    const ONE: bool,
    const KINDS: usize,
    const APPROVED: bool,
> Registration<reply::raw::Lane<'s, 'd, D, A, E, K, ONE, KINDS>, Issuer<'a, 'd>, APPROVED>
{
    pub fn index(&self) -> reply::raw::LaneIndex {
        self.owner.index
    }

    pub fn try_register(
        self,
        token: &mut region::Token<region::Identity<'d>>,
        accept: [recv::Accepted; KINDS],
        terminal: (K, Option<Waker<'d>>),
    ) -> Result<Response<'s, 'd, D, A, E, K, ONE, KINDS>, attach::Error> {
        let Self { owner, proof } = self;
        if APPROVED {
            return Ok(Registration::bind(owner, proof).register(token, accept, terminal));
        }
        Ok(Reserved::try_new(&reply::raw::Group::<_, 0>(owner), proof)?
            .register(token, accept, terminal))
    }
}

impl<'s, 'd, D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize>
    Reserved<'_, 'd, &'s reply::raw::Arena<'d, D, A, E, K, ONE, KINDS>, 0>
{
    pub(in crate::reply) fn register(
        self,
        token: &mut region::Token<region::Identity<'d>>,
        accept: [recv::Accepted; KINDS],
        (tag, wake): (K, Option<Waker<'d>>),
    ) -> Response<'s, 'd, D, A, E, K, ONE, KINDS> {
        self.publish(
            token,
            &mut MaybeUninit::uninit(),
            ([].into(), accept),
            (tag, accept, wake),
        )
        .into_inner()
    }
}
