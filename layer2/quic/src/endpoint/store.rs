use crate::endpoint::net;
use o3::{data::line, proof::outcome};

/// a memory budget
pub(super) struct Purse {
    most: usize,
    kept: usize,
}

/// one connection's share of a budget
#[derive(Default)]
pub(super) struct Share(usize);

/// bytes a connection may still buffer
#[derive(Clone, Copy)]
pub(super) struct Room(pub(super) usize);

/// stream buffer memory, and the connections waiting for it
pub(super) struct Store {
    purse: Purse,
    least: usize,
    floor: usize,
    pub(super) line: Line<1>,
}

#[derive(Default)]
pub(super) struct Pages<'d> {
    pub(super) spare: Option<net::Page<'d>>,
    pub(super) line: Line<0>,
}

/// list links of every connection, for the three queues
pub(super) struct Links(line::Rows<(), 3>);

/// a queue of connections, each in it at most once
pub(super) struct Line<const I: usize>(line::Line<(), I>);

impl Links {
    pub(super) const NEW: Self = Self(line::Rows::BLANK);

    /// adds links up to `row`
    pub(super) fn reach(&mut self, row: u32) -> Result<(), outcome::Depleted> {
        while self.0.key(row).is_none() {
            self.0.room()?.push(());
        }
        Ok(())
    }
}

impl<const I: usize> Default for Line<I> {
    fn default() -> Self {
        Self(line::Line::BLANK)
    }
}

impl<const I: usize> Line<I> {
    pub(super) const fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(super) fn wait(&mut self, links: &mut Links, row: u32) {
        if let Some(at) = links.0.key(row) {
            self.0.push_back(&mut links.0, at);
        }
    }

    pub(super) fn next(&mut self, links: &mut Links) -> Option<u32> {
        let (at, ()) = self.0.pop_front(&mut links.0)?;
        Some(at.number())
    }

    pub(super) fn last(&mut self, links: &mut Links) -> Option<u32> {
        let at = self.0.back()?;
        self.0.remove(&mut links.0, at)?;
        Some(at.number())
    }

    pub(super) fn leave(&mut self, links: &mut Links, row: u32) {
        if let Some(at) = links.0.key(row) {
            self.0.remove(&mut links.0, at);
        }
    }
}

impl Purse {
    pub(super) const fn new(most: usize) -> Self {
        Self { most, kept: 0 }
    }

    pub(super) const fn room(&self) -> usize {
        self.most.saturating_sub(self.kept)
    }

    pub(super) const fn settle(&mut self, from: usize, to: usize) {
        self.kept = self.kept + to - from;
    }
}

impl Room {
    pub(super) const fn is_short(self, most: usize) -> bool {
        self.0 < most
    }
}

impl Store {
    pub(super) fn new(most: usize, least: usize) -> Self {
        Self {
            purse: Purse::new(most),
            least,
            floor: 0,
            line: Line::default(),
        }
    }

    pub(super) fn room(&self, share: &Share) -> Room {
        Room(self.purse.room().max(self.least).saturating_sub(share.0))
    }

    pub(super) fn settle(&mut self, share: &mut Share, from: usize, to: usize) -> Room {
        self.purse.settle(from, to);
        share.0 = share.0 + to - from;
        self.room(share)
    }

    pub(super) const fn back(&mut self, share: &mut Share) {
        use std::mem::replace;
        self.purse.settle(replace(&mut share.0, 0), 0);
    }

    pub(super) fn wait(&mut self, links: &mut Links, row: u32) {
        self.floor = self.purse.kept;
        self.line.wait(links, row);
    }

    pub(super) const fn calls(&self, size: usize) -> usize {
        if self.purse.kept < self.floor {
            self.purse.room() / size
        } else {
            0
        }
    }
}
