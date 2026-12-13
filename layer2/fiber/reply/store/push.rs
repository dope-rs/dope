use crate::reply::{
    self, input, order,
    recv::Accepted,
    retain::Wake,
    usage::{self, Footprint, amount, amount::Amount as _},
};
use o3::{
    depot::queue::pool::fair::credit::{self, Cutoff},
    mem::{self, credit::fair, slot},
};
use std::{borrow::Borrow, convert::Infallible, marker::PhantomData};

type Selected<'a, 's, 'd, D, A, E, K, const ONE: bool, const KINDS: usize, P> = credit::Ordered<
    'a,
    's,
    'd,
    P,
    K,
    super::State<'d, E>,
    [Option<Accepted>; KINDS],
    Wake<'d>,
    reply::Items<D, A, ONE>,
>;

pub struct Push<
    'a,
    's,
    'd,
    D,
    A: amount::Amount,
    E = D,
    K = (),
    const ONE: bool = false,
    const KINDS: usize = 1,
    P = ((), ()),
> {
    front: Option<Selected<'a, 's, 'd, D, A, E, K, ONE, KINDS, P>>,
}

impl<'a, 's: 'a, 'd, D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize, P>
    Push<'a, 's, 'd, D, A, E, K, ONE, KINDS, P>
{
    pub fn new(
        lane: super::Lane<'s, 'd, D, A, E, K, ONE, KINDS, P>,
        token: &'a mut super::Gate<'d>,
    ) -> Self {
        Self {
            front: lane.route.front(token),
        }
    }

    pub fn tag(&self) -> Option<&K> {
        self.front.as_ref()?.tag()
    }

    pub fn terminal_tag(&self) -> Option<&K> {
        self.front.as_ref()?.terminal_tag()
    }

    pub fn front(&self) -> order::Front {
        let Some(front) = &self.front else {
            return order::Front::Empty;
        };
        match &front.state().end {
            super::End::Open if matches!(front.data().as_slice(), [Some(Accepted::Unit)]) => {
                order::Front::Denied
            }
            super::End::Open => order::Front::Open,
            _ => order::Front::Detached,
        }
    }

    pub fn complete(self) -> order::Depth {
        self.close(()).unwrap_or(order::Depth::ZERO)
    }

    pub fn cutoff(&self) -> Cutoff<'d, P> {
        self.front
            .as_ref()
            .map_or(Cutoff::EMPTY, credit::Ordered::cutoff)
    }

    pub fn complete_at(self, cutoff: Option<Cutoff<'d, P>>) -> (order::Depth, bool) {
        let clear = is_reached(cutoff, self.cutoff());
        (self.complete(), clear)
    }

    pub fn complete_tag(self) -> Option<order::Removed<'a, 's, 'd, K>> {
        self.close(())
    }

    pub fn fail<C, R>(self, cause: &C) -> Option<R>
    where
        E: for<'v> From<&'v C>,
        R: From<order::Removed<'a, 's, 'd, K>>,
    {
        self.close(super::Cause(cause))
    }

    fn close<R>(self, terminal: impl Into<super::End<E>>) -> Option<R>
    where
        R: From<order::Removed<'a, 's, 'd, K>>,
    {
        let (front, state, _, queue) = self.front?.split();
        let removed = if let (super::End::Open, Some(queue)) = (&state.end, queue) {
            let end = terminal.into();
            let _ = queue.cancel_wait();
            order::Slot { front, state }.close(end)
        } else {
            order::Removed::pop(front, None)
        };
        Some(removed.into())
    }

    pub fn try_failure(
        &mut self,
    ) -> Result<super::Failure<'a, 's, 'd, D, A, E, K, ONE, KINDS>, order::Front> {
        let selected = self.front.take().ok_or(order::Front::Empty)?;
        if !matches!(selected.state().end, super::End::Open) {
            self.front = Some(selected);
            return Err(order::Front::Detached);
        }
        let (front, state, accepted, Some(queue)) = selected.split() else {
            unreachable!("settled")
        };
        Ok(super::Failure {
            order: order::Slot { front, state },
            target: input::Collected {
                acceptance: accepted,
                queue,
            },
        })
    }

    pub fn try_fail(mut self, value: E) -> Result<order::Depth, usage::InsertError<E>>
    where
        E: Footprint,
    {
        let failure = match self.try_failure() {
            Ok(failure) => failure,
            Err(front) => return Err(usage::InsertError::Front { value, front }),
        };
        failure
            .try_fail(value)
            .map(Into::into)
            .map_err(|(value, cause)| cause.insert(value))
    }
}

struct Direct<V, D>(V, PhantomData<D>);

impl<D: Footprint, V: Borrow<D>> Footprint for Direct<V, D> {
    type Amount = D::Amount;

    fn footprint(&self) -> Self::Amount {
        self.0.borrow().footprint()
    }
}

impl<D: Footprint, V: Borrow<D> + mem::raw::Convert<D>> input::Record<D> for Direct<V, D> {
    type Error = Infallible;

    fn try_write<'p, B>(
        self,
        out: slot::Vacant<'p, D, B>,
    ) -> Result<slot::Occupied<'p, D, B>, Self::Error> {
        Ok(out.insert(mem::raw::Convert::into(self.0)))
    }
}

impl<'a, 's: 'a, 'd, D, A: amount::Amount, E, K, const ONE: bool, P>
    Push<'a, 's, 'd, D, A, E, K, ONE, 1, P>
{
    pub fn input(&mut self) -> Result<input::Target<'_, 's, 'd, D, A, ONE>, order::Front> {
        let front = self.front.as_mut().ok_or(order::Front::Empty)?;
        let (state, accepted, queue) = front.parts().ok_or(order::Front::Detached)?;
        if !matches!(state.end, super::End::Open) {
            return Err(order::Front::Detached);
        }
        input::Target::new(
            input::Collected {
                acceptance: accepted,
                queue,
            },
            &mut state.signal,
        )
    }

    pub fn try_push<V>(mut self, value: V) -> Result<(), usage::InsertError<V>>
    where
        D: Footprint<Amount = A>,
        V: Borrow<D> + mem::raw::Convert<D>,
    {
        let record = Direct(value, PhantomData::<D>);
        let result = match self.input() {
            Ok(input::Target::Discard) => return Ok(()),
            Ok(input::Target::Single(target)) => target.try_record(record),
            Ok(input::Target::Collected(target)) => target.try_record(record),
            Err(front) => {
                return Err(usage::InsertError::Front {
                    value: record.0,
                    front,
                });
            }
        };
        let Ok(()) = result.map_err(|(record, cause)| cause.insert(record.0))?;
        Ok(())
    }
}

fn is_reached<'d, P>(cutoff: Option<Cutoff<'d, P>>, front: Cutoff<'d, P>) -> bool {
    cutoff.is_some_and(|end| end.is_empty() || end == front)
}

impl<'a, 's: 'a, 'd, D, A: amount::Amount, E, K, P> Push<'a, 's, 'd, D, A, E, K, true, 0, P> {
    pub fn ack(
        &mut self,
        amount: usage::Counted,
        cutoff: Option<Cutoff<'d, P>>,
    ) -> Result<(order::Depth, bool), usage::InsertError<()>> {
        let front = self.cutoff();
        let super::Failure { order, target } = self.try_failure()?;
        target
            .queue
            .try_count(fair::Value::new(amount.packed()))
            .map_err(|cause| usage::Acquire::from(cause).insert(()))?;
        Ok((
            order.close(super::End::Acknowledged).into(),
            is_reached(cutoff, front),
        ))
    }

    pub fn try_complete<R: input::Record<D, Amount = A, Error = Infallible>>(
        &mut self,
        record: R,
        cutoff: Option<Cutoff<'d, P>>,
    ) -> Result<(order::Depth, bool), usage::InsertError<()>> {
        let front = self.cutoff();
        let super::Failure { order, target } = self.try_failure()?;
        let Ok(()) = target
            .try_record(record)
            .map_err(|refused| refused.1.insert(()))?;
        Ok((
            order.close(super::End::Complete).into(),
            is_reached(cutoff, front),
        ))
    }
}
