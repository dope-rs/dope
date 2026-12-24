use crate::{conn, post, worker};
use dope::queue;
use dope_sys::{kernel, ring};
use std::num;

pub struct Rooms<const PAGES: usize> {
    come: queue::Room,
    gone: Option<queue::Room>,
    blanks: u32,
    sends: num::NonZeroU8,
}

impl<const PAGES: usize> Rooms<PAGES> {
    pub fn new<'x, C: post::Courier<'x>>(
        blanks: u32,
        sends: num::NonZeroU8,
    ) -> Result<Self, kernel::Error> {
        use dope_sys::ring::HEAD;
        use std::num::NonZeroU32;
        let pages = const {
            assert!(PAGES > 0);
            NonZeroU32::MIN.saturating_add(PAGES as u32 - 1)
        };
        let gone = match NonZeroU32::new(blanks) {
            Some(count) => Some(conn::Rooms::windows(count, C::TX)?),
            None => None,
        };
        Ok(Self {
            come: conn::Rooms::windows(pages, HEAD + C::RX)?,
            gone,
            blanks,
            sends,
        })
    }

    pub fn mount<'d, C: post::Courier<'d>, N: worker::Nat, K: ring::raw::Kernel>(
        &'d mut self,
        bed: &'d mut post::Bed<'d, N>,
        ring: &mut queue::Ring<'d, K>,
        slot: queue::Slot<'d>,
        courier: C,
        host: &mut C::Host,
    ) -> Result<post::Posts<'d, C, N, PAGES>, conn::Miss> {
        let count = PAGES + self.blanks as usize;
        let pages = bed.pages.write(Box::new_uninit_slice(count));
        let sends = bed
            .sends
            .write(Box::new_uninit_slice(self.sends.get().into()));
        let blanks = self.gone.iter_mut().flat_map(queue::Room::pages);
        let lane = ring
            .lease()
            .ok_or(conn::Miss::Field)?
            .lane(pages, self.come.pages().chain(blanks));
        let lease = ring.lease().ok_or(conn::Miss::Field)?;
        post::Posts::new(slot, lane, (lease, sends), courier, host, ring).map_err(conn::Miss::Pool)
    }
}
