use crate::reply::{
    self, Batch, order,
    recv::{
        self, attach,
        groups::{self, Members},
    },
    retain::{self, pool},
    usage::{self, amount},
};
use dope::core::driver::schedule::ready::wake::Waker;
use o3::{
    base::cell::region,
    depot::{self, index::Initialized},
    mem::{rc, slot},
};
use std::{
    cell::Cell,
    mem::MaybeUninit,
    ops::ControlFlow,
    task::{self, ready},
};

pub struct Receiver<R, const N: usize = 0> {
    pub(in crate::reply) arena: R,
    pub(in crate::reply) lane: reply::raw::LaneIndex,
    pub(in crate::reply) slots: (reply::raw::Index, [reply::raw::Index; N]),
}

type PollItem<T, E> = task::Poll<Result<Option<T>, E>>;

impl<'s, R, const N: usize> Receiver<&'s R, N> {
    pub fn split<'a>(
        group: slot::Occupied<'a, Self>,
    ) -> (
        Receiver<&'s R>,
        Members<impl ExactSizeIterator<Item = Receiver<&'s R>> + 'a, N>,
    )
    where
        's: 'a,
    {
        let super::Cursor {
            lane: (arena, lane),
            slots: (terminal, commands),
            ..
        } = super::Cursor::new(group);
        let single = move |&index| Receiver {
            arena,
            lane,
            slots: (index, []),
        };
        (single(terminal), Members(commands.iter().map(single)))
    }
}

impl<'s, 'd, D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize, const N: usize>
    Receiver<&'s reply::raw::Arena<'d, D, A, E, K, ONE, KINDS>, N>
{
    pub const fn lane(&self) -> reply::raw::Lane<'s, 'd, D, A, E, K, ONE, KINDS> {
        reply::raw::Lane {
            arena: self.arena,
            index: self.lane,
        }
    }

    pub fn retire_group(group: slot::Occupied<'_, Self>) {
        retire_tail(group.lane(), &group.slots.1, group.slots.0);
    }
}

pub(super) fn retire_tail<D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize>(
    lane: reply::raw::Lane<'_, '_, D, A, E, K, ONE, KINDS>,
    commands: &[reply::raw::Index],
    terminal: reply::raw::Index,
) {
    for &index in commands {
        lane.arena
            .backing
            .resources
            .defer(reply::raw::Retired::new(index));
    }
    pool::Lane::new(lane).defer(reply::raw::Retired::new(terminal));
}

impl<'d, D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize>
    Receiver<&reply::raw::Arena<'d, D, A, E, K, ONE, KINDS>>
{
    /// # Safety
    /// The receiver still owns this admission. Exclude all lane and order access
    /// to its tag until the returned borrow ends.
    pub unsafe fn tag_mut(&mut self) -> Option<&mut K> {
        let live =
            unsafe { depot::raw::Proof::<_, Initialized<Self>>::new((self.arena, self.slots.0)) };
        unsafe { (*reply::raw::Arena::entry(&live)).member.tag.as_mut() }
    }

    pub fn retire_order(self, _token: &region::Token<region::Identity<'d>>) -> order::State {
        let live =
            unsafe { depot::raw::Proof::<_, Initialized<Self>>::new((self.arena, self.slots.0)) };
        let linked = unsafe { (*reply::raw::Arena::entry(&live)).member.tag.is_some() };
        self.retire();
        match linked {
            true => order::State::Linked,
            false => order::State::Detached,
        }
    }

    pub fn retire(self) {
        pool::Lane::new(self.lane()).defer(reply::raw::Retired::new(self.slots.0));
    }

    pub fn retire_in(
        self,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Option<reply::raw::Released> {
        // SAFETY: this consumed receiver owns the terminal in this arena.
        let retired = unsafe {
            let key = self.arena.backing.resources.key(self.slots.0);
            depot::raw::Proof::new((self.slots.0, key))
        };
        let freed = self.arena.retire(token, retired);
        if freed.is_none() {
            pool::Lane::new(self.lane()).wake();
        }
        freed
    }
}

impl<'s, 'd, D, A: amount::Amount, E, K> Receiver<&'s reply::raw::Arena<'d, D, A, E, K>> {
    /// # Safety
    /// After Ready, end the sole admission without retiring or polling it again.
    pub unsafe fn poll_all(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        wake: Option<Waker<'d>>,
    ) -> task::Poll<Result<Batch<'s, 'd, D, A, E, K>, E>> {
        let mut slot = reply::raw::Arena::slot(token, self);
        let result = ready!(slot.end(wake));
        let contents = match result {
            Ok(_) if !slot.entry.get_mut().state.owner.data.is_empty() => {
                // SAFETY: Ready transfers this sole admission to the completed batch.
                Some(reply::raw::Terminal(unsafe {
                    depot::raw::Proof::new((self.arena, self.slots.0))
                }))
            }
            result => {
                unsafe { slot.backing.resources.key(slot.index) }.defer_retire();
                let _ = result?;
                None
            }
        };
        task::Poll::Ready(Ok(Batch { contents }))
    }
}

impl<'s, 'd, D, A: amount::Amount, E, K, const N: usize>
    Receiver<&'s reply::raw::Arena<'d, D, A, E, K>, N>
{
    pub fn poll_unit(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        wake: Option<Waker<'d>>,
    ) -> task::Poll<Result<(), E>> {
        reply::raw::Arena::slot(token, self)
            .end(wake)
            .map(|result| result.map(drop))
    }

    /// Writes the leading values to `rows` and subsequent outcomes to `outcomes`. Returns the prefix length.
    pub fn collect<V, F>(
        group: slot::Occupied<'_, Self>,
        token: &mut region::Token<region::Identity<'d>>,
        settled: bool,
        rows: &[Cell<MaybeUninit<V>>; N],
        outcomes: &[Cell<MaybeUninit<F>>; N],
    ) -> usize
    where
        A: usage::ValueAmount,
        V: From<retain::raw::Node<'s, 'd, D, A>>,
        F: From<retain::raw::Node<'s, 'd, D, A>> + From<task::Poll<Option<E>>> + From<rc::Error>,
    {
        let (terminal, commands) = Self::split(group);
        let pool = &terminal.arena.backing.resources;
        let pending = if settled {
            terminal.retire();
            None
        } else {
            Some(terminal)
        };
        let mut outputs = commands.into_iter().zip(rows).zip(outcomes);
        let prefix = outputs
            .by_ref()
            .position(|((command, row), outcome)| {
                let failed = command.observe(token, row, outcome).is_break();
                pool.defer(reply::raw::Retired::new(command.slots.0));
                failed
            })
            .unwrap_or(N);
        for ((command, _), outcome) in outputs {
            let _ = command.observe(token, outcome, outcome);
            pool.defer(reply::raw::Retired::new(command.slots.0));
        }
        if let Some(terminal) = pending {
            terminal.retire();
        }
        prefix
    }
}

impl<'s, 'd, D, A: usage::ValueAmount, E, K, const KINDS: usize>
    Receiver<&'s reply::raw::Arena<'d, D, A, E, K, false, KINDS>>
{
    pub fn poll_first<F: From<E> + From<rc::Error>>(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        wake: Option<Waker<'d>>,
    ) -> PollItem<retain::raw::Node<'s, 'd, D, A>, F> {
        let mut slot = reply::raw::Arena::slot(token, self);
        let _ = ready!(slot.end(wake))?;
        task::Poll::Ready(slot.try_first::<false>().map_err(F::from))
    }

    pub fn observe<V, F>(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        value: &Cell<MaybeUninit<V>>,
        failure: &Cell<MaybeUninit<F>>,
    ) -> ControlFlow<()>
    where
        V: From<retain::raw::Node<'s, 'd, D, A>>,
        F: From<task::Poll<Option<E>>> + From<rc::Error>,
    {
        let mut slot = reply::raw::Arena::slot(token, self);
        let cause = match slot.end(None) {
            task::Poll::Ready(Ok(_)) => match slot.try_node::<false, _>(value) {
                Ok(ControlFlow::Continue(())) => return ControlFlow::Continue(()),
                Ok(ControlFlow::Break(())) => F::from(task::Poll::Ready(None)),
                Err(error) => F::from(error),
            },
            task::Poll::Ready(Err(error)) => F::from(task::Poll::Ready(Some(error))),
            task::Poll::Pending => F::from(task::Poll::Pending),
        };
        failure.set(MaybeUninit::new(cause));
        ControlFlow::Break(())
    }

    pub fn poll_stream<F: From<E> + From<rc::Error>>(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        wake: Option<Waker<'d>>,
    ) -> PollItem<retain::raw::Node<'s, 'd, D, A>, F> {
        let mut slot = reply::raw::Arena::slot(token, self);
        if let Some(node) = slot.try_first::<true>()? {
            return task::Poll::Ready(Ok(Some(node)));
        }
        let _ = ready!(slot.end(wake))?;
        task::Poll::Ready(Ok(None))
    }
}

impl<'s, 'd, D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize>
    Receiver<&'s reply::raw::Arena<'d, D, A, E, K, ONE, KINDS>>
{
    pub fn try_new(
        lane: reply::raw::Lane<'s, 'd, D, A, E, K, ONE, KINDS>,
        token: &mut region::Token<region::Identity<'d>>,
        issue: &mut region::Token<region::Identity<'d, 1>>,
        accept: [recv::Accepted; KINDS],
        tag: K,
    ) -> Result<Self, attach::Error> {
        groups::raw::Registration::new(lane, issue).try_register(token, accept, (tag, None))
    }
}

impl<'s, 'd, D, A: amount::Amount, E, K, const KINDS: usize>
    Receiver<&'s reply::raw::Arena<'d, D, A, E, K, false, KINDS>>
{
    pub fn poll_held<'out, F: From<E> + From<rc::Error>>(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        wake: Option<Waker<'d>>,
        place: slot::raw::Vacant<'out, retain::Retained<'s, 'd, D>>,
    ) -> PollItem<slot::Occupied<'out, retain::Retained<'s, 'd, D>>, F> {
        let mut slot = reply::raw::Arena::slot(token, self);
        let _ = ready!(slot.end(wake))?;
        let Some(front) = slot.front::<false>() else {
            return task::Poll::Ready(Ok(None));
        };
        let node = front.retain().map_err(F::from)?;
        task::Poll::Ready(Ok(Some(retain::Retained::place(
            place,
            node.value,
            node._claim,
        ))))
    }
}

impl<'d, D, A: amount::Amount, K, const KINDS: usize>
    Receiver<&reply::raw::Arena<'d, D, A, D, K, false, KINDS>>
{
    pub fn poll_next(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        wake: Option<Waker<'d>>,
    ) -> task::Poll<Option<D>> {
        let mut slot = reply::raw::Arena::slot(token, self);
        // SAFETY: this FIFO belongs to the exclusively loaned slot in this arena.
        let owner = &mut slot.entry.get_mut().state.owner;
        if let Some(front) = unsafe { slot.backing.items.fifo_front(&mut owner.data) } {
            let (value, amount) = front.detach().into_inner();
            let key = unsafe { slot.backing.resources.key(slot.index) };
            // SAFETY: this removed item still owns its unchanged amount in this slot's sum.
            unsafe { owner.sum.refund::<true, _>(key, amount) };
            return task::Poll::Ready(Some(value));
        }
        slot.end(wake).map(Result::err)
    }
}
