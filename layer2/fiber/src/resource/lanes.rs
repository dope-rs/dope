use dope::queue;
use dope_manifold::{conn, desk, worker};
use dope_sys::ring;
use std::num;

/// the connections of a pool, not mounted yet
pub struct Lanes<'d, U, I> {
    pub(crate) dial: desk::Dial<'d, U, I>,
    pub(crate) count: num::NonZeroU32,
    pub(crate) rooms: &'d mut Option<conn::Rooms>,
}

impl<'d, U: desk::Pool, I> Lanes<'d, U, I> {
    pub(crate) fn mount<L, N, K, H>(
        self,
        place: &'d mut conn::Bed<'d, L, N>,
        ring: &mut queue::Ring<'d, K>,
        host: &mut H,
    ) -> Result<conn::Conns<'d, L, N>, conn::Miss>
    where
        L: conn::Kind<'d, Door = desk::Dial<'d, U, I>, Protocol: desk::Carry<'d, U, Host = H>>,
        N: worker::Nat + 'd,
        K: ring::raw::Kernel,
        H: desk::Lend<'d, U, I>,
    {
        let rooms = conn::Rooms::new::<L>(self.count).map_err(conn::Miss::Pool)?;
        let rooms = self.rooms.insert(rooms);
        rooms.mount(place, ring, self.dial, host)
    }
}
