use std::mem::MaybeUninit;

use dope_core::io::transfer;
use dope_net::link::egress::{self, Rejection, data, lane::Lane};
use o3::{
    base::cell::region,
    depot::arena::linked::row,
    mem::{Rejected, slot},
};

use crate::network::conn::egress::{
    NonEmpty, Pending, credit,
    metadata::{Local, batch, pool::Taken},
    reserve::{demand, error},
};

type Token<'d> = region::Token<region::Identity<'d>>;
type Head<'q, 't, 'd, T, K, M, D> = row::Published<
    'q,
    't,
    'd,
    T,
    <M as credit::Access<'d>>::Tag<K>,
    transfer::NonZero,
    <M as credit::Access<'d>>::Book,
    D,
>;

pub struct Queue<
    'q,
    'd,
    T,
    K: Copy = (),
    M: credit::Access<'d> = credit::Ready<'d>,
    D: demand::Mode = demand::Fallible,
> {
    pub(crate) row: row::Lane<'q, 'd, T, M::Tag<K>, transfer::NonZero, M::Book, D>,
}

impl<'d, T, K: Copy, M: credit::Access<'d>, D: demand::Mode> Copy for Queue<'_, 'd, T, K, M, D> {}

impl<'d, T, K: Copy, M: credit::Access<'d>, D: demand::Mode> Clone for Queue<'_, 'd, T, K, M, D> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<'q, 'd, T, K: Copy, M: credit::Access<'d>, D: demand::Mode> Queue<'q, 'd, T, K, M, D> {
    pub(crate) fn lane(self) -> Lane {
        Lane::at(self.row.index())
    }

    pub fn is_empty(&self) -> bool {
        self.row.is_empty()
    }

    pub fn pending(&self) -> Pending {
        if self.is_empty() {
            Pending::Absent
        } else {
            Pending::Present
        }
    }

    pub fn can_acquire(&self, plan: batch::Plan) -> bool {
        self.row.account().can_charge(plan.amount())
    }

    pub(crate) fn front<'t>(self, token: &'t mut Token<'d>) -> Option<Head<'q, 't, 'd, T, K, M, D>>
    where
        'q: 't,
    {
        self.row.front(token)
    }

    pub(crate) fn try_push<E: From<Rejection>>(
        self,
        token: &mut Token<'d>,
        charge: egress::Charge,
        body: T,
        tag: K,
    ) -> Result<(), Rejected<T, E>> {
        let geometry = match charge.try_geometry() {
            Ok(geometry) => geometry,
            Err(cause) => return Err(Rejected::new(body, Rejection::from(cause).into())),
        };
        if !self.row.account().fits([1, geometry.resident().raw()]) {
            let error = Rejection::LaneCapacity { charge };
            return Err(Rejected::new(body, error.into()));
        }
        let taken = match self.try_one(token, geometry) {
            Ok(taken) => taken,
            Err(cause) => {
                let error = Rejection::Capacity { charge, cause };
                return Err(Rejected::new(body, error.into()));
            }
        };
        taken.commit(token, body, tag, geometry);
        Ok(())
    }

    pub(crate) fn try_one(
        self,
        token: &mut Token<'d>,
        geometry: egress::Geometry,
    ) -> Result<Taken<'q, 'd, T, K, M, D>, egress::Admission> {
        let cause = match self.row.try_one(token, geometry.resident().raw()) {
            Ok(slot) => return Ok(Taken(slot)),
            Err(cause) => cause,
        };
        let amount = [1, geometry.resident().raw()];
        Err(match cause {
            row::Admission::Storage => egress::Admission::Storage {
                lane: self.lane(),
                requested: credit::balance(amount),
                available: egress::Entries::new(0),
            },
            row::Admission::Credit(cause) => credit::error(self.lane(), amount, cause),
        })
    }
}

impl<'d, T, M: credit::Access<'d>, D: demand::Mode> Queue<'_, 'd, T, (), M, D> {
    pub fn try_enqueue(self, token: &mut Token<'d>, body: T) -> Result<(), Rejected<T, Rejection>>
    where
        T: data::Payload<'d>,
    {
        self.try_push(token, body.extent::<true>(), body, ())
    }

    pub fn try_insert(
        self,
        token: &mut Token<'d>,
        load: NonEmpty<T>,
    ) -> Result<(), error::Capacity<T>> {
        let geometry = load.geometry();
        let taken = match self.try_one(token, geometry) {
            Ok(taken) => taken,
            Err(cause) => return Err(error::Capacity { load, cause }),
        };
        taken.commit(token, load.into_inner(), (), geometry);
        Ok(())
    }
}

impl<'q, 'd, T> Queue<'q, 'd, T, (), Local> {
    pub fn take_front<'t>(
        self,
        token: &'t mut Token<'d>,
    ) -> Option<row::Front<'q, 't, 'd, T, transfer::NonZero>>
    where
        'q: 't,
    {
        self.row.take_front(token)
    }
}

type Book<'d> = <credit::Ready<'d> as credit::Access<'d>>::Book;

pub(crate) struct Acks<'q, 't, 'd, T, K: Copy, D> {
    heads: row::Acks<'q, 't, 'd, T, MaybeUninit<K>, transfer::NonZero, Book<'d>, D>,
    bytes: Option<transfer::NonZero>,
}

impl<'q, 'd, T, K: Copy, D: demand::Mode> Queue<'q, 'd, T, K, credit::Ready<'d>, D> {
    pub(crate) fn acks<'t>(
        self,
        token: &'t mut Token<'d>,
        bytes: transfer::NonZero,
    ) -> Acks<'q, 't, 'd, T, K, D>
    where
        'q: 't,
    {
        Acks {
            heads: self.row.acks(token),
            bytes: Some(bytes),
        }
    }
}

impl<'q: 't, 't, T, K: Copy, D> Acks<'q, 't, '_, T, K, D> {
    pub(crate) fn pop(&mut self) -> Option<slot::Occupied<'_, (T, MaybeUninit<K>)>> {
        let used = transfer::Len::from_nonzero(self.bytes.take()?);
        let head = self.heads.head()?;
        let size = transfer::Len::from_nonzero(head.left());
        let delta = used.abs_diff(size).nonzero();
        if let Some(left) = delta
            && used < size
        {
            head.shrink(left);
            return None;
        }
        self.bytes = delta;
        Some(head.pop())
    }
}

const _: () = {
    assert!(size_of::<Queue<'static, 'static, (), (), Local>>() == 2 * size_of::<usize>());
};
