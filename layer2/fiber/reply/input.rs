use crate::reply::{
    order,
    recv::Accepted,
    retain::Wake,
    store::Signal,
    usage::{self, Acquire, amount::Amount},
};
use o3::{
    depot::queue::pool::fair::credit,
    mem::{credit::fair, slot},
};

/// One measured input that writes its retained value directly into the admitted row.
pub trait Record<D>: usage::Footprint {
    type Error;

    fn try_write<'p, B>(
        self,
        out: slot::Vacant<'p, D, B>,
    ) -> Result<slot::Occupied<'p, D, B>, Self::Error>;
}

pub enum Target<'a, 's, 'd, D, A: Amount, const ONE: bool = false> {
    Single(Single<'a, 's, 'd, D, A, ONE>),
    Collected(Collected<'a, 's, 'd, D, A, ONE>),
    Discard,
}

type Queue<'a, 's, 'd, D, A, const ONE: bool> =
    credit::ChainMut<'a, 's, 'd, D, <A as Amount>::Packed, Wake<'d>, ONE, true>;

pub struct Collected<'a, 's, 'd, D, A: Amount, const ONE: bool = false, const KINDS: usize = 1> {
    pub(in crate::reply) acceptance: &'a mut [Option<Accepted>; KINDS],
    pub(in crate::reply) queue: Queue<'a, 's, 'd, D, A, ONE>,
}

pub struct Single<'a, 's, 'd, D, A: Amount, const ONE: bool = false> {
    target: Collected<'a, 's, 'd, D, A, ONE>,
    signal: &'a mut Signal<'d>,
    accepted: Accepted,
}

impl<'a, 's, 'd, D, A: Amount, const ONE: bool> Target<'a, 's, 'd, D, A, ONE> {
    pub(in crate::reply) fn new(
        target: Collected<'a, 's, 'd, D, A, ONE>,
        signal: &'a mut Signal<'d>,
    ) -> Result<Self, order::Front> {
        let [Some(accepted)] = *target.acceptance else {
            return Ok(Self::Discard);
        };
        Ok(match accepted {
            Accepted::Unit => return Err(order::Front::Denied),
            Accepted::Complete => Self::Collected(target),
            _ => Self::Single(Single {
                target,
                signal,
                accepted,
            }),
        })
    }
}

impl<D, A: Amount, const ONE: bool> Single<'_, '_, '_, D, A, ONE> {
    pub fn try_record<R: Record<D, Amount = A>>(
        self,
        record: R,
    ) -> Result<Result<(), R::Error>, (R, Acquire)> {
        let wait = matches!(self.accepted, Accepted::Payload);
        let result = publish(self.target.queue, wait, record)?;
        if result.is_ok() {
            if matches!(self.accepted, Accepted::First) {
                *self.target.acceptance = [None];
            }
            self.signal.notify();
        }
        Ok(result)
    }
}

impl<D, A: Amount, const ONE: bool, const KINDS: usize> Collected<'_, '_, '_, D, A, ONE, KINDS> {
    pub fn try_record<R: Record<D, Amount = A>>(
        self,
        record: R,
    ) -> Result<Result<(), R::Error>, (R, Acquire)> {
        publish(self.queue, KINDS == 0, record)
    }
}

fn publish<D, R: Record<D>, const ONE: bool>(
    queue: Queue<'_, '_, '_, D, R::Amount, ONE>,
    wait: bool,
    record: R,
) -> Result<Result<(), R::Error>, (R, Acquire)> {
    let amount = fair::Value::new(record.footprint().packed());
    let vacant = match queue.try_vacant(amount, wait, wait) {
        Ok(vacant) => vacant,
        Err(cause) => return Err((record, cause.into())),
    };
    Ok(vacant.try_insert(|out| record.try_write(out)))
}
