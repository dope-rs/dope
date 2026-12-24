use crate::{
    conn::{
        self,
        seat::{self, pick, sealed},
    },
    io, worker,
};
use dope::{queue, timer, wake};
use dope_sys::ring;
use o3::proof::outcome;
use std::{mem, num};

/// all rows share `WINDOWS` receive buffers of `RX` and twice as many send buffers of `TX`
pub enum Pick<const ROWS: u32, const WINDOWS: usize> {}

impl<const R: u32, const W: usize> conn::Intake for Pick<R, W> {
    const ROWS: u32 = {
        use crate::conn::Own;
        assert!(W.is_power_of_two() && W * 3 <= 1 << 16);
        Own::<R>::ROWS
    };
}

impl<const R: u32, const W: usize> sealed::Sealed for Pick<R, W> {
    type Seats<'d, P: io::Protocol<'d>, N: worker::Nat + 'd> = seat::Windows<'d, P, N, W>;
    type Bed<'d, P: io::Protocol<'d>, N: worker::Nat + 'd> = pick::Bed<'d, P::Load>;

    fn size<'d, P: io::Protocol<'d>>(_: num::NonZeroU32) -> [(num::NonZeroU32, usize); 2] {
        use dope::queue::{Basin, Wave};
        use dope_sys::ring::Depth;
        let count = Depth::fixed::<W>().get();
        let twice = count.saturating_add(count.get());
        [(count, Basin::size(P::RX)), (twice, Wave::size(P::TX))]
    }

    fn mount<'d, P: io::Protocol<'d>, N: worker::Nat + 'd, K: ring::raw::Kernel>(
        rows: num::NonZeroU32,
        rooms: &'d mut [queue::Room; 2],
        bed: &'d mut mem::MaybeUninit<Self::Bed<'d, P, N>>,
        ring: &mut queue::Ring<'d, K>,
    ) -> Result<seat::Windows<'d, P, N, W>, conn::Miss> {
        let pages = ring.lease().ok_or(conn::Miss::Field)?;
        let slow = ring.lease().ok_or(conn::Miss::Field)?;
        let fast = ring.lease().ok_or(conn::Miss::Field)?;
        let count = rows.get() as usize;
        let bed = bed.write(pick::Bed {
            slow: Box::new_uninit_slice(count),
            loads: Box::new_uninit_slice(W * 2),
        });
        let fields = (pages, slow, fast);
        seat::Windows::new(rooms, fields, &mut bed.slow, &mut bed.loads, ring)
    }

    fn land<'d, K, N: worker::Nat, X: ring::raw::Kernel>(
        conns: &mut conn::Conns<'d, K, N>,
        batch: &mut worker::Batch<'_, 'd, X>,
        now: timer::Tick,
        host: &mut <K::Protocol as io::Protocol<'d>>::Host,
        bell: &'d wake::Bell,
    ) -> worker::Run
    where
        K: conn::Kind<'d, Intake = Self>,
    {
        use crate::conn::seat::pick::go::go;
        match &conns.stock.house {
            Some(house) if !house.calm => {
                go::<true, _, _, _, _, _, _>(conns, batch, now, host, bell)
            }
            _ => go::<false, _, _, _, _, _, _>(conns, batch, now, host, bell),
        }
    }

    #[inline(always)]
    fn calm<'d, K, N: worker::Nat, Y: pick::Why<'d, N, K::Protocol>>(
        conns: &mut conn::Conns<'d, K, N>,
        row: u32,
        why: Y,
        site: (&io::Pass<'d>, &mut <K::Protocol as io::Protocol<'d>>::Host),
        slots: queue::Slots<'_, 'd, queue::Two>,
    ) -> Result<(), outcome::Dry>
    where
        K: conn::Kind<'d, Intake = Self>,
    {
        use crate::conn::seat::pick::turn::enter;
        enter(conns, row, why, site, slots)
    }
}
