use crate::{
    conn::{self, seat::sealed::Sealed as _},
    io, worker,
};
use dope::{limit, queue};
use dope_sys::{kernel, ring};
use std::num;

/// buffers for the connections of a kind
pub struct Rooms {
    rows: num::NonZeroU32,
    windows: [queue::Room; 2],
}

impl Rooms {
    pub(crate) fn windows(
        count: num::NonZeroU32,
        size: usize,
    ) -> Result<queue::Room, kernel::Error> {
        let Some(size) = num::NonZeroU32::new(size as u32) else {
            use dope_sys::kernel::raw::Native;
            Native::invalid(format_args!("window of {size}"))
        };
        queue::Room::new(count, size)
    }

    /// `rest`: what a connection keeps of ours, by the cheapest door and by the dearest; `work`: beyond that while it works
    pub const fn need<'x, K: conn::Kind<'x>>(rest: [u32; 2], work: u32) -> limit::Need {
        let [come, gone] = [
            <K::Protocol as io::Protocol>::RX,
            <K::Protocol as io::Protocol>::TX,
        ];
        limit::Need {
            rest,
            work,
            window: 2 * (come + gone) as u32,
        }
    }

    pub fn new<'x, K: conn::Kind<'x>>(rows: num::NonZeroU32) -> Result<Self, kernel::Error> {
        let [come, gone] = K::Intake::size::<K::Protocol>(rows);
        Ok(Self {
            rows,
            windows: [
                Self::windows(come.0, come.1)?,
                Self::windows(gone.0, gone.1)?,
            ],
        })
    }

    pub fn mount<'d, K: conn::Kind<'d>, N: worker::Nat, R: ring::raw::Kernel>(
        &'d mut self,
        bed: &'d mut conn::Bed<'d, K, N>,
        ring: &mut queue::Ring<'d, R>,
        door: K::Door,
        host: &mut <K::Protocol as io::Protocol<'d>>::Host,
    ) -> Result<conn::Conns<'d, K, N>, conn::Miss> {
        use crate::conn::{Intake, life::Door};
        let rows = self.rows.get();
        let most = K::Intake::ROWS;
        if rows > most {
            return Err(conn::Miss::Rows { most });
        }
        let files = ring.files(rows).ok_or(conn::Miss::Files)?;
        let gate = ring.lease().ok_or(conn::Miss::Field)?;
        let depth = K::Door::depth(rows) as usize;
        let peers = bed.peers.write(Box::new_uninit_slice(depth));
        let seats = K::Intake::mount(self.rows, &mut self.windows, &mut bed.seats, ring)?;
        Ok(conn::Conns::new(
            rows,
            seats,
            files,
            (gate, peers),
            door,
            host,
        ))
    }
}
