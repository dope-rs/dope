use crate::play;
use std::{mem, net, ops};

/// a slot of the played kernel, and its peer
#[derive(Clone, Copy)]
pub struct Slot<'n> {
    pub(super) net: &'n play::Net,
    pub(super) at: u32,
}

impl<'n> Slot<'n> {
    pub(super) const fn new(net: &'n play::Net, at: u32) -> Self {
        Self { net, at }
    }

    /// completes a pending accept
    pub fn come(self, from: Option<net::SocketAddr>) {
        use dope_sys::socket::addr::Internet;
        let mut state = self.net.0.borrow_mut();
        let mut f = state.remove(self.at, &[play::What::Accept]);
        match from.as_ref().map(Internet::from) {
            Some(at) => f.greet(at.as_addr().as_bytes()).expect("a guest"),
            None => {
                use dope_sys::socket::addr::{HEADER, Unix};
                let unix = Unix::native::<true>(b"nobody").expect("a path");
                let name = &unix.as_addr().as_bytes()[..HEADER];
                f.greet(name).expect("a guest");
            }
        }
        state.land(f, 0, 0);
    }

    /// answer a pending receive now with bytes that must fit in one buffer
    pub fn bytes(self, bytes: &[u8]) {
        let mut state = self.net.0.borrow_mut();
        let at = state.at(self.at, &play::READ).expect("a flight like it");
        state.bytes(at, bytes);
    }

    /// queue the peer's bytes for a pending or future receive, delivering as much as fits
    pub fn say(self, bytes: &[u8]) {
        let mut state = self.net.0.borrow_mut();
        state.peers.entry(self.at).or_default().said.extend(bytes);
        state.hear(self.at);
    }

    /// takes back the peer's unread bytes
    pub fn back(self) -> Vec<u8> {
        let mut state = self.net.0.borrow_mut();
        mem::take(&mut state.peers.entry(self.at).or_default().said)
    }

    /// ends the peer's side after its last byte
    pub fn hush(self) {
        let mut state = self.net.0.borrow_mut();
        state.peers.entry(self.at).or_default().is_over = true;
        state.hear(self.at);
    }

    /// set how many bytes the peer can take without waiting, with None for no limit
    pub fn space(self, count: Option<usize>) {
        let mut state = self.net.0.borrow_mut();
        state.peers.entry(self.at).or_default().space = count;
    }

    /// take the bytes the peer received from nonblocking sends since the last call
    pub fn got(self) -> Vec<u8> {
        let mut state = self.net.0.borrow_mut();
        mem::take(&mut state.peers.entry(self.at).or_default().got)
    }

    /// complete a pending send with up to `most` bytes and return those bytes
    pub fn sent(self, most: usize) -> Vec<u8> {
        let mut state = self.net.0.borrow_mut();
        let mut f = state.remove(self.at, &[play::What::Send]);
        let bytes = f.read(most).expect("bytes");
        state.land(f, bytes.len() as i32, 0);
        bytes
    }

    pub fn done(self, what: play::What) {
        self.answer(what, 0, 0);
    }

    pub fn fail(self, what: play::What, code: i32) {
        use libc::ECANCELED;
        assert!(
            code > 0 && code != ECANCELED,
            "nobody answers {code} to {what:?} on slot {}",
            self.at
        );
        self.answer(what, -code, 0);
    }

    /// completes with any value and flags, even impossible ones
    pub fn answer(self, what: play::What, value: i32, flags: u32) {
        let mut state = self.net.0.borrow_mut();
        let f = state.remove(self.at, &[what]);
        let rest = state.land(f, value, flags);
        state.flying.extend(rest);
    }
}

impl Slot<'_> {
    pub fn is_flying(self, what: play::What) -> bool {
        self.net.0.borrow().find(self.at, &[what]).is_some()
    }

    pub fn peek(self, what: play::What) -> Option<play::Held> {
        let mut state = self.net.0.borrow_mut();
        let mut all = state.flying.iter_mut();
        let f = all.find(|f| f.fits(self.at, &[what]))?;
        Some(play::Held {
            told: f.told,
            stays: f.entry().is_many(),
            left: f.entry().left(),
            bytes: match what {
                play::What::Send => f.read(usize::MAX).expect("bytes"),
                _ => Vec::new(),
            },
            peer: f.peer().ok(),
        })
    }

    /// address range of a pending receive or send, and whether a shutdown reached it
    pub fn span(self, what: play::What) -> Option<(ops::Range<usize>, bool)> {
        use dope_sys::ring::raw::{RECV, SEND};
        let state = self.net.0.borrow();
        let flight = state.find(self.at, &[what])?;
        let entry = flight.entry();
        let start = entry.address as usize;
        matches!(
            (what, entry.code),
            (play::What::Recv, RECV) | (play::What::Send, SEND)
        )
        .then(|| (start..start + entry.length as usize, flight.told))
    }

    /// bytes available in the next receive buffer, zero if no receive or buffer is ready
    pub fn room(self) -> usize {
        let mut state = self.net.0.borrow_mut();
        let mut all = state.flying.iter();
        let at = all.position(|f| f.fits(self.at, &play::READ));
        at.map_or(0, |at| state.room(at))
    }
}
