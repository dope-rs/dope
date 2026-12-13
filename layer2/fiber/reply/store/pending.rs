use crate::reply::{
    Batch, Response,
    store::{Arena, Gate, Node, PollItem, PollResult, Receiver, Replies, Single},
    usage::{ValueAmount, amount::Amount},
};
use dope::core::driver::schedule::ready::wake::Address;
use o3::{
    depot::queue::pool::fair::credit,
    mem::{rc, slot},
};
use std::{
    ops::ControlFlow,
    task::{Poll, ready},
};

pub struct Pending<R: Replies, const N: usize = 0>(pub(in crate::reply) R::Pending<N>);

type Filled<'a, T, B> = Result<slot::Occupied<'a, T, B>, slot::Vacant<'a, T, B>>;

impl<R: Replies> From<Receiver<R>> for Pending<R>
where
    R::Pending<0>: From<R::Receipt<0>>,
{
    fn from(receiver: Receiver<R>) -> Self {
        Self(receiver.0.into())
    }
}

impl<R: Replies, const N: usize> Default for Pending<R, N>
where
    R::Pending<N>: Default,
{
    fn default() -> Self {
        Self(Default::default())
    }
}

impl<'s, 'd, D, A: Amount, E, K, P, const N: usize>
    Pending<&'s Arena<'d, D, A, E, K, false, 1, P>, N>
{
    pub const fn new() -> Self {
        Self(credit::Pending::new())
    }

    pub fn poll_unit(&self, token: &mut Gate<'d>, wake: Option<Address<'d>>) -> PollResult<(), E> {
        let Some(terminal) = self.0.get() else {
            return Poll::Pending;
        };
        let (state, _, mut queue) = terminal.observe(token);
        state.end(&mut queue, wake).map(|result| result.map(drop))
    }

    pub fn retire_group(&mut self) {
        let Some((terminal, commands)) = self.0.split() else {
            return;
        };
        for command in commands {
            command.defer();
        }
        Receiver::<&Arena<'_, D, A, E, K, false, 1, P>>(terminal).retire();
    }

    pub fn try_collect<'a, V, F, B>(
        &mut self,
        token: &mut Gate<'d>,
        settled: bool,
        output: slot::Vacant<'a, slot::Packed<V, F, N>, B>,
    ) -> Filled<'a, slot::Packed<V, F, N>, B>
    where
        A: ValueAmount,
        V: From<Node<'s, 'd, D, A::Packed>> + 'a,
        F: From<Node<'s, 'd, D, A::Packed>> + From<Poll<Option<E>>> + From<rc::Error> + 'a,
    {
        let Some((terminal, commands)) = self.0.split() else {
            return Err(output);
        };
        let terminal = Receiver::<&Arena<'_, D, A, E, K, false, 1, P>>(terminal);
        let pending = if settled {
            terminal.retire();
            None
        } else {
            Some(terminal)
        };
        let mut commands = commands.into_iter();
        let mut rows = output.pack();
        let head = 'filled: {
            let mut outcomes = loop {
                let place = match rows.next() {
                    ControlFlow::Break(head) => break 'filled head,
                    ControlFlow::Continue(place) => place,
                };
                let Some(command) = commands.next() else {
                    unreachable!("command")
                };
                let value = observe(&command, token);
                match value {
                    Ok(node) => rows = place.row(V::from(node)),
                    Err(cause) => {
                        let outcomes = place.insert(cause);
                        command.defer();
                        break outcomes;
                    }
                }
                command.defer();
            };
            loop {
                let place = match outcomes.next() {
                    ControlFlow::Break(head) => break head,
                    ControlFlow::Continue(place) => place,
                };
                let Some(command) = commands.next() else {
                    unreachable!("command")
                };
                let outcome = match observe(&command, token) {
                    Ok(node) => F::from(node),
                    Err(cause) => cause,
                };
                outcomes = place.insert(outcome);
                command.defer();
            }
        };
        if let Some(terminal) = pending {
            terminal.retire()
        }
        Ok(head)
    }
}

fn observe<'s, 'd, D, A: credit::Positive, E, K, P, F>(
    command: &Single<'s, 'd, D, A, E, K, P>,
    token: &mut Gate<'d>,
) -> Result<Node<'s, 'd, D, A>, F>
where
    F: From<Poll<Option<E>>> + From<rc::Error>,
{
    let (state, _, mut queue) = command.observe(token);
    let cause = match state.end(&mut queue, None) {
        Poll::Ready(Ok(_)) => match queue.front() {
            Some(front) => return Ok(front.try_node::<false>()?),
            None => Poll::Ready(None),
        },
        Poll::Ready(Err(cause)) => Poll::Ready(Some(cause)),
        Poll::Pending => Poll::Pending,
    };
    Err(F::from(cause))
}

impl<'s, 'd, D, A: Amount, E, K, P> Pending<&'s Arena<'d, D, A, E, K, false, 1, P>> {
    pub fn take(&mut self) -> Option<Response<'s, 'd, D, A, E, K, false, 1, P>> {
        Some(Receiver(self.0.occupied()?.take().0))
    }

    pub fn tag_mut<'a>(&'a mut self, token: &'a mut Gate<'d>) -> Option<(u32, &'a mut K)> {
        let receipt = self.0.occupied()?.into_mut();
        Some((receipt.ordinal(), receipt.tag_mut(token)?))
    }

    pub fn poll_all(
        &mut self,
        token: &mut Gate<'d>,
        wake: Option<Address<'d>>,
    ) -> PollResult<Batch<'s, 'd, D, A, E, K, P>, E> {
        let Some(slot) = self.0.occupied() else {
            return Poll::Pending;
        };
        let mut finished = match credit::Receipt::finish(slot, token) {
            Ok(finished) => finished,
            Err(state) => return state.wait(wake),
        };
        let (state, _, mut queue) = finished.observe();
        let result = state.result(&mut queue);
        let contents = match result {
            Ok(_) if queue.queued()[0] != 0 => Some(finished),
            result => {
                Receiver::<&Arena<'_, D, A, E, K, false, 1, P>>(finished.into_inner()).retire();
                let _ = result?;
                None
            }
        };
        Poll::Ready(Ok(Batch { contents }))
    }
}

impl<'s, 'd, D, A: ValueAmount, E, K, P> Pending<&'s Arena<'d, D, A, E, K, false, 1, P>> {
    pub fn poll_first<F: From<E> + From<rc::Error>>(
        &self,
        token: &mut Gate<'d>,
        wake: Option<Address<'d>>,
    ) -> PollItem<Node<'s, 'd, D, A::Packed>, F> {
        let Some(terminal) = self.0.get() else {
            return Poll::Pending;
        };
        let (state, _, mut queue) = terminal.observe(token);
        let _ = ready!(state.end(&mut queue, wake))?;
        Poll::Ready(
            queue
                .front()
                .map(credit::Front::try_node::<false>)
                .transpose()
                .map_err(F::from),
        )
    }

    pub fn poll_stream<F: From<E> + From<rc::Error>>(
        &self,
        token: &mut Gate<'d>,
        wake: Option<Address<'d>>,
    ) -> PollItem<Node<'s, 'd, D, A::Packed>, F> {
        let Some(terminal) = self.0.get() else {
            return Poll::Pending;
        };
        let (state, _, queue) = terminal.observe(token);
        match queue.into_front() {
            Ok(front) => Poll::Ready(Ok(Some(front.try_node::<true>()?))),
            Err(mut queue) => {
                let _ = ready!(state.end(&mut queue, wake))?;
                Poll::Ready(Ok(None))
            }
        }
    }
}
