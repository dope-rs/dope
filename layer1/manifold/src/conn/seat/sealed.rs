use crate::{
    conn::{
        self,
        seat::{self, pick},
    },
    io, worker,
};
use dope::{queue, timer, wake};
use dope_sys::ring;
use o3::proof::outcome;
use std::{mem, num};

pub trait Sealed: Sized {
    const OWN: bool = false;
    type Seats<'d, P: io::Protocol<'d>, N: worker::Nat + 'd>: seat::Turns<'d, P>;
    type Bed<'d, P: io::Protocol<'d>, N: worker::Nat + 'd>;

    fn size<'d, P: io::Protocol<'d>>(rows: num::NonZeroU32) -> [(num::NonZeroU32, usize); 2];
    fn mount<'d, P: io::Protocol<'d>, N: worker::Nat + 'd, K: ring::raw::Kernel>(
        rows: num::NonZeroU32,
        rooms: &'d mut [queue::Room; 2],
        bed: &'d mut mem::MaybeUninit<Self::Bed<'d, P, N>>,
        ring: &mut queue::Ring<'d, K>,
    ) -> Result<Self::Seats<'d, P, N>, conn::Miss>;
    fn land<'d, K, N: worker::Nat, R: ring::raw::Kernel>(
        conns: &mut conn::Conns<'d, K, N>,
        batch: &mut worker::Batch<'_, 'd, R>,
        now: timer::Tick,
        host: &mut <K::Protocol as io::Protocol<'d>>::Host,
        bell: &'d wake::Bell,
    ) -> worker::Run
    where
        K: conn::Kind<'d, Intake = Self>;

    /// the fast path of a turn; on `Dry` nothing has happened
    fn calm<'d, K, N: worker::Nat>(
        _: &mut conn::Conns<'d, K, N>,
        _: u32,
        _: pick::Why<'d, N, K::Protocol>,
        _: (
            &io::Shared<'d>,
            &mut <K::Protocol as io::Protocol<'d>>::Host,
        ),
        _: queue::Slots<'_, 'd, queue::Two>,
    ) -> Result<(), outcome::Dry>
    where
        K: conn::Kind<'d, Intake = Self>,
    {
        Err(outcome::Dry)
    }
}
