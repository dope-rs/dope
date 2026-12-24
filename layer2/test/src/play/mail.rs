use crate::play;
use dope_sys::socket::addr;

/// a slot of a datagram socket, and its sender
#[derive(Clone, Copy)]
pub struct Mail<'n> {
    net: &'n play::Net,
    at: u32,
}

impl<'n> Mail<'n> {
    pub(super) const fn new(net: &'n play::Net, at: u32) -> Self {
        Self { net, at }
    }

    /// uses up the next page, returns its flags
    pub fn buffer(self) -> u32 {
        let mut state = self.net.0.borrow_mut();
        let flight = state.find(self.at, &[play::What::Listen]);
        let group = flight.expect("a receive that listens").entry().group;
        let table = state.tables.get_mut(&group).expect("table");
        table.rows.pick(0).expect("a page").land()
    }

    /// delivers a datagram, returns its address in the page
    pub fn packet(self, from: Option<addr::Internet>, bytes: &[u8]) -> usize {
        use crate::play::{SPOILT, put};
        use dope_sys::ring::{HEAD, raw::MORE};
        let mut state = self.net.0.borrow_mut();
        let f = state.remove(self.at, &[play::What::Listen]);
        let table = state.tables.get_mut(&f.entry().group).expect("table");
        let page = table.rows.pick(0).expect("receive page");
        let name = from.as_ref().map_or(&[][..], |at| at.as_addr().as_bytes());
        let count = bytes.len().min(page.room.len() - HEAD);
        let cut = if count < bytes.len() {
            use libc::MSG_TRUNC;
            MSG_TRUNC
        } else {
            0
        };
        let words = [name.len() as u32, 0, bytes.len() as u32, cut as u32];
        let mut message = words.map(u32::to_ne_bytes).as_flattened().to_vec();
        message.extend(name);
        message.resize(HEAD, SPOILT);
        message.extend(&bytes[..count]);
        put(page.room, &message);
        let at = page.room.as_ptr().addr() + HEAD;
        let flags = MORE | page.land();
        let rest = state.land(f, message.len() as i32, flags);
        state.flying.extend(rest);
        at
    }

    /// complete the pending send of datagrams at `index`, or fail it with `error`
    pub fn batch(self, index: usize, error: Option<i32>) -> play::Batch {
        let mut state = self.net.0.borrow_mut();
        let mut all = (0..state.flying.len()).filter(|at| {
            let f = &state.flying[*at];
            f.fits(self.at, &[play::What::Packets])
        });
        let at = all.nth(index).expect("packets");
        let mut f = state.flying.remove(at);
        let batch = f.batch().expect("packets");
        let count: usize = batch.packets.iter().map(|packet| packet.1.len()).sum();
        state.land(f, error.map_or(count as i32, |code| -code), 0);
        batch
    }
}
