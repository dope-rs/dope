use crate::endpoint::net;
use o3::{data::line, proof::outcome};

/// a page kept for a packet that is sent again, and the connections waiting for one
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

    /// takes `row` out, if it stands here
    pub(super) fn leave(&mut self, links: &mut Links, row: u32) -> Option<u32> {
        let at = links.0.key(row)?;
        self.0.remove(&mut links.0, at)?;
        Some(row)
    }

    pub(super) fn first(&self) -> Option<u32> {
        self.0.front().map(|at| at.number())
    }
}
