use crate::reply::{
    self, Batch, Terminal, layout, order,
    recv::{self, attach, groups::Members},
    retain::{self, grant::payload, pool},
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
    pub(in crate::reply) terminal: reply::raw::Index,
    pub(in crate::reply) commands: [reply::raw::Index; N],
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

    fn slot<'a>(
        &self,
        token: &'a mut region::Token<region::Identity<'d>>,
    ) -> reply::raw::Slot<'a, 's, 'd, D, A, E, KINDS>
    where
        's: 'a,
    {
        reply::raw::Arena::slot(token, unsafe {
            depot::raw::Proof::<_, Initialized<Self>>::new((self.arena, self.terminal))
        })
    }

    pub fn split<'a>(
        group: slot::Occupied<'a, Self>,
    ) -> (
        Receiver<&'s reply::raw::Arena<'d, D, A, E, K, ONE, KINDS>>,
        Members<
            impl ExactSizeIterator<Item = Receiver<&'s reply::raw::Arena<'d, D, A, E, K, ONE, KINDS>>>
            + 'a,
            N,
        >,
    )
    where
        's: 'a,
        'd: 's,
        D: 'a,
        E: 'a,
        K: 'a,
        A: 'a,
    {
        let lane = group.lane();
        let terminal = Receiver::single(lane, group.terminal);
        let mut place = group.into_uninit();
        // SAFETY: this consumed owner lends the unchanged initialized indices for 'a.
        let commands = unsafe { &(*place.get_mut().as_ptr()).commands };
        (
            terminal,
            Members(
                commands
                    .iter()
                    .map(move |&index| Receiver::single(lane, index)),
            ),
        )
    }
}

impl<'s, 'd, D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize>
    Receiver<&'s reply::raw::Arena<'d, D, A, E, K, ONE, KINDS>>
{
    pub(in crate::reply) fn single(
        lane: reply::raw::Lane<'s, 'd, D, A, E, K, ONE, KINDS>,
        terminal: reply::raw::Index,
    ) -> Self {
        Self {
            arena: lane.arena,
            lane: lane.index,
            terminal,
            commands: [],
        }
    }

    pub fn retire_order(self, token: &region::Token<region::Identity<'d>>) -> order::State {
        let order = reply::raw::Arena::order_of(token, unsafe {
            depot::raw::Proof::<_, Initialized<Self>>::new((self.arena, self.terminal))
        });
        self.retire();
        order
    }

    pub fn retire(self) {
        pool::Lane::new(self.lane()).defer(reply::raw::Retired::new(self.terminal));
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
        let mut slot = self.slot(token);
        let result = ready!(slot.end::<false, E>(wake));
        let contents = match result {
            Ok(()) if !slot.state.owner.data.is_empty() => Some(Terminal {
                arena: self.arena,
                index: self.terminal,
            }),
            result => {
                unsafe { slot.backing.resources.key(slot.index) }.defer_retire();
                result?;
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
        self.slot(token).end::<false, E>(wake)
    }
}

impl<'s, 'd, D, A: usage::ValueAmount, E, K, const KINDS: usize>
    Receiver<&'s reply::raw::Arena<'d, D, A, E, K, false, KINDS>>
{
    pub fn poll_first<F: From<E> + From<rc::Error>>(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        wake: Option<Waker<'d>>,
    ) -> task::Poll<Result<Option<retain::raw::Node<'s, 'd, D, A>>, F>> {
        let mut slot = self.slot(token);
        ready!(slot.end::<false, F>(wake))?;
        task::Poll::Ready(slot.try_first().map_err(F::from))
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
        let mut slot = self.slot(token);
        let cause = match slot.end::<false, E>(None) {
            task::Poll::Ready(Ok(())) => match slot.try_node(value) {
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
    ) -> task::Poll<Result<Option<retain::raw::Node<'s, 'd, D, A>>, F>> {
        let mut slot = self.slot(token);
        if let Some(node) = slot.try_first()? {
            return task::Poll::Ready(Ok(Some(node)));
        }
        ready!(slot.end::<false, F>(wake))?;
        task::Poll::Ready(Ok(None))
    }
}

impl<'s, 'd, D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize>
    Receiver<&'s reply::raw::Arena<'d, D, A, E, K, ONE, KINDS>>
{
    pub fn poll_held<'out, F: From<E> + From<rc::Error>>(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        wake: Option<Waker<'d>>,
        place: <layout::Layout<ONE> as retain::Output<'out, 's, 'd, D, A>>::Place,
    ) -> task::Poll<
        Result<Option<<layout::Layout<ONE> as retain::Output<'out, 's, 'd, D, A>>::Value>, F>,
    >
    where
        layout::Layout<ONE>: retain::Output<'out, 's, 'd, D, A>,
    {
        let mut slot = self.slot(token);
        ready!(slot.end::<false, F>(wake))?;
        let owner = &mut slot.state.owner;
        let Some((index, front)) = (unsafe { slot.backing.items.fifo_front(&owner.data) }) else {
            return task::Poll::Ready(Ok(None));
        };
        let amount = payload::Value::new(front.1.usage());
        let (data, retained) = amount.split();
        let key = unsafe { slot.backing.resources.key(slot.index) };
        let held = match key.try_hold(retained) {
            Ok(held) => held,
            Err(cause) => return task::Poll::Ready(Err(F::from(cause))),
        };
        let item = depot::raw::Arena::fifo_detach(unsafe {
            depot::raw::Proof::new(((&slot.backing.items, &mut owner.data), index))
        });
        let retained =
            <layout::Layout<ONE> as retain::Output<'out, 's, 'd, D, A>>::store(place, item, held);
        unsafe { owner.sum.take(amount) };
        key.release_data(data);
        task::Poll::Ready(Ok(Some(retained)))
    }
}

impl<'s, 'd, D, A: amount::Amount, K, const KINDS: usize>
    Receiver<&'s reply::raw::Arena<'d, D, A, D, K, false, KINDS>>
{
    pub fn poll_next(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        wake: Option<Waker<'d>>,
    ) -> task::Poll<Option<D>> {
        let mut slot = self.slot(token);
        if let Some(index) = slot.state.owner.data.head() {
            // SAFETY: this exact live head and FIFO belong to the exclusively loaned slot.
            let (value, amount) = depot::raw::Arena::fifo_detach(unsafe {
                depot::raw::Proof::new(((&slot.backing.items, &mut slot.state.owner.data), index))
            })
            .into_inner();
            let key = unsafe { slot.backing.resources.key(slot.index) };
            // SAFETY: this removed item still owns its unchanged amount in this slot's sum.
            unsafe { pool::Payload::new(&mut slot.state.owner.sum, key).remove(amount) }.release();
            return task::Poll::Ready(Some(value));
        }
        match ready!(slot.end::<true, D>(wake)) {
            Ok(()) => task::Poll::Ready(None),
            Err(value) => task::Poll::Ready(Some(value)),
        }
    }
}
impl<'s, 'd, D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize>
    Receiver<&'s reply::raw::Arena<'d, D, A, E, K, ONE, KINDS>>
{
    pub fn try_new(
        lane: reply::raw::Lane<'s, 'd, D, A, E, K, ONE, KINDS>,
        token: &mut region::Token<region::Identity<'d>>,
        accept: [recv::Accepted; KINDS],
        tag: K,
    ) -> Result<Self, attach::Error> {
        Ok(lane
            .reserve::<0>(token)?
            .publish(
                &mut MaybeUninit::uninit(),
                ([].into(), accept),
                (tag, accept),
            )
            .into_inner())
    }
}
