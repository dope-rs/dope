use crate::{
    conn::{
        self,
        seat::{self, own, sealed},
    },
    io, worker,
};
use dope::{queue, timer, wake};
use dope_sys::ring;
use std::{mem, num};

/// a buffer of `RX` and one of `TX` for each of 1 to 1048575 rows, which we dial; for accepted ones take `Pick`
///
/// ```compile_fail,E0080
/// use dope_manifold::conn::{Intake, Own};
///
/// const ROWS: u32 = Own::<0>::ROWS;
/// ```
pub enum Own<const ROWS: u32> {}

impl<const ROWS: u32> conn::Intake for Own<ROWS> {
    const ROWS: u32 = {
        assert!(ROWS > 0 && ROWS < 1 << 20);
        ROWS
    };
}

impl<const ROWS: u32> sealed::Sealed for Own<ROWS> {
    const OWN: bool = true;
    type Seats<'d, P: io::Protocol<'d>, N: worker::Nat + 'd> = seat::Owned<'d, P, N>;
    type Bed<'d, P: io::Protocol<'d>, N: worker::Nat + 'd> = own::Bed<'d, N, P::Load>;

    fn size<'d, P: io::Protocol<'d>>(rows: num::NonZeroU32) -> [(num::NonZeroU32, usize); 2] {
        [(rows, P::RX), (rows, P::TX)]
    }

    fn mount<'d, P: io::Protocol<'d>, N: worker::Nat, K: ring::raw::Kernel>(
        rows: num::NonZeroU32,
        [come, gone]: &'d mut [queue::Room; 2],
        bed: &'d mut mem::MaybeUninit<Self::Bed<'d, P, N>>,
        ring: &mut queue::Ring<'d, K>,
    ) -> Result<seat::Owned<'d, P, N>, conn::Miss> {
        use crate::conn::seat::Pair;
        let count = rows.get() as usize;
        let bed = bed.write(own::Bed {
            pages: Box::new_uninit_slice(2 * count),
            loads: Box::new_uninit_slice(count),
        });
        let pages = Pair::new(come.pages(), gone.pages());
        Ok(seat::Owned::new(
            pages,
            &mut bed.pages,
            &mut bed.loads,
            ring.lease().ok_or(conn::Miss::Field)?,
            ring.lease().ok_or(conn::Miss::Field)?,
        ))
    }

    fn land<'d, K, N: worker::Nat, R: ring::raw::Kernel>(
        conns: &mut conn::Conns<'d, K, N>,
        batch: &mut worker::Batch<'_, 'd, R>,
        now: timer::Tick,
        host: &mut <K::Protocol as io::Protocol<'d>>::Host,
        bell: &'d wake::Bell,
    ) -> worker::Run
    where
        K: conn::Kind<'d, Intake = Self>,
    {
        let mut run = worker::Run::None;
        while let Some(event) = batch.front() {
            if seat::Owned::one(conns, event, now, host, bell).is_err() {
                return run;
            }
            run = worker::Run::Some;
        }
        worker::Run::Dry
    }
}
