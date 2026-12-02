use o3::base::Either;
use std::mem::MaybeUninit;

use dope_core::driver::{self, route::Identity};
use dope_net::link::egress::data;
use o3::{buffer::resident::bound::AtMost, mem::slot};

use crate::network::{
    connection::egress::{
        self, exec,
        reserve::{self, error::Full},
    },
    listener::{
        conn::{self, Ctx},
        writer::{self, memory::WRITE_BUF_CAP},
    },
    wire,
};

pub mod body;
mod direct;
pub mod error;
pub mod output;

pub use output::{Measurement, Output};

pub const HEADER_CAPACITY: usize = WRITE_BUF_CAP;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Deferred {
    Turn,
    Capacity,
    OrderedDrain,
}

#[derive(Debug)]
pub enum Reject {
    Geometry(Full),
    Header,
}

#[derive(Clone, Copy)]
#[repr(u8)]
pub enum End {
    Open,
    Shutdown,
    Close,
}

impl<
    'ctx,
    'w,
    'd: 'w,
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy,
    M: exec::Mode,
> conn::Ctx<'ctx, 'w, 'd, ID, W, B, K, M>
{
    pub fn try_output<'turn, 'out>(
        &'turn mut self,
        driver: &'turn mut driver::Local<'d>,
        output: &'out mut MaybeUninit<
            Output<'turn, 'w, 'd, ID, W, B, K, M, reserve::Capacity<HEADER_CAPACITY>, M::Bound>,
        >,
    ) -> Result<
        slot::Occupied<
            'out,
            Output<'turn, 'w, 'd, ID, W, B, K, M, reserve::Capacity<HEADER_CAPACITY>, M::Bound>,
        >,
        error::Admission,
    >
    where
        for<'mode> reserve::Capacity<HEADER_CAPACITY>: TryFrom<&'mode writer::Reserve<M>>,
    {
        Output::prepare(self, driver, output, MaybeUninit::uninit())
    }
}

impl<'a, 'w, 'd: 'w, ID: Identity, W, B, K, M> conn::Ctx<'a, 'w, 'd, ID, W, B, K, M>
where
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy,
    M: exec::Mode,
{
    pub fn try_prefix<'turn, 'out>(
        &'turn mut self,
        driver: &'turn mut driver::Local<'d>,
        output: &'out mut MaybeUninit<
            Output<'turn, 'w, 'd, ID, W, B, K, M, reserve::Prefix<HEADER_CAPACITY>, AtMost<0>, ()>,
        >,
    ) -> Result<
        slot::Occupied<
            'out,
            Output<'turn, 'w, 'd, ID, W, B, K, M, reserve::Prefix<HEADER_CAPACITY>, AtMost<0>, ()>,
        >,
        error::Admission,
    > {
        Output::prepare(self, driver, output, ())
    }
}

impl<'a, 'w, 'd: 'w, ID: Identity, W, B, K, M> conn::Ctx<'a, 'w, 'd, ID, W, B, K, M>
where
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d> + 'd,
    K: Copy + 'd,
    M: exec::Mode,
{
    pub fn admit<'body, S: o3::mem::raw::Convert<B, BRANCH> + 'd, const BRANCH: u8>(
        &mut self,
        value: slot::Occupied<'body, (egress::NonEmpty<S, M::Bound>, K)>,
        driver: &mut driver::Local<'d>,
    ) -> Result<
        (),
        o3::mem::Rejected<slot::Occupied<'body, (egress::NonEmpty<S, M::Bound>, K)>, body::Error>,
    > {
        let Ctx {
            source,
            state,
            schedule,
            writes,
            slots,
            pending,
            queue,
            work,
        } = self;
        let (work, reservation, geometry, now, schedule) =
            match body::reserve_body::<ID, W, _, K, M, _, _>(
                source,
                &state.send,
                schedule.as_deref_mut(),
                writes,
                *queue,
                &value.0,
                *work,
                driver,
            ) {
                Ok(reserved) => reserved,
                Err(cause) => return Err(o3::mem::Rejected::new(value, cause)),
            };
        let (value, tag) = value.into_inner();
        match &reservation {
            Either::Left(home) => {
                let flight = unsafe { &mut *home.home.as_ref().get() };
                flight.source.write((
                    <S as o3::mem::raw::Convert<B, BRANCH>>::into(value.into_inner()),
                    MaybeUninit::new(tag),
                ));
            }
            Either::Right(index) => {
                let cell = driver
                    .region_token()
                    .borrow_mut(&queue.pool.store.node(*index).cell);
                cell.value.write((
                    Either::Right(<S as o3::mem::raw::Convert<B, BRANCH>>::into(
                        value.into_inner(),
                    )),
                    MaybeUninit::new(tag),
                ));
            }
        }
        unsafe {
            body::publish_body::<ID, W, _, K, M>(
                source,
                &mut state.send,
                schedule,
                slots,
                *pending,
                *queue,
                reservation,
                geometry,
                work,
                now,
                driver,
            );
        }
        Ok(())
    }
}
