use crate::common;
use dope_manifold::{conn, io, worker};
use dope_test::play;
use std::net;

/// slot 0 is the ring's, slot 1 the port's
pub(super) const FIRST: u32 = 2;

pub(crate) struct Game<'r, 'd, K: conn::Kind<'d>, T: play::Taker = play::Enter> {
    pub(crate) lab: play::Lab<'r, 'd, conn::Conns<'d, K, worker::Zero>, play::Engine<T>>,
    pub(crate) gauge: common::Gauge,
}

impl<'d, K: conn::Kind<'d>, T: play::Taker> Game<'_, 'd, K, T>
where
    <K::Protocol as io::Protocol<'d>>::Host: worker::Host,
{
    /// the peer of a row
    pub(crate) const fn peer(&self, row: u32) -> play::Slot<'_> {
        self.lab.net.at(FIRST + row)
    }

    /// a client connects on the first open accept; returns its row
    pub(crate) fn come(&mut self, from: Option<net::SocketAddr>) -> u32 {
        let is_free = |row: &u32| self.peer(*row).is_flying(play::What::Accept);
        let row = (0..1000).find(is_free).expect("a free row");
        self.peer(row).come(from);
        self.lab.pass();
        row
    }

    pub(crate) fn open(&mut self) -> u32 {
        self.come(None)
    }

    /// connects the first `count` clients
    pub(crate) fn fill(&mut self, count: u32) {
        for row in 0..count {
            self.peer(row).come(None);
            self.lab.pass();
        }
    }

    /// the operations submitted, accepts left out and what bounds a connection
    pub(crate) fn asked(&self) -> Vec<play::What> {
        let mut log = self.lab.net.log();
        log.retain(|what| !matches!(what, play::What::Accept | play::What::Set));
        log
    }

    /// row 0 sends `chunks` and reads `most` bytes at a time; returns what it read
    pub(crate) fn talk(&mut self, chunks: &[&[u8]], most: usize) -> Vec<u8> {
        let mut heard = Vec::new();
        for mut bytes in chunks.iter().copied() {
            while !bytes.is_empty() {
                let room = self.peer(0).room();
                assert!(room > 0, "nobody listens to him");
                let (head, rest) = bytes.split_at(bytes.len().min(room));
                self.peer(0).bytes(head);
                self.lab.pass();
                while self.peer(0).is_flying(play::What::Send) {
                    heard.extend(self.peer(0).sent(most));
                    self.lab.pass();
                }
                bytes = rest;
            }
        }
        heard
    }
}
