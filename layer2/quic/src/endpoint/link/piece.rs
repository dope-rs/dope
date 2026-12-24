use crate::{endpoint::link, stream};
use dope::timer;
use dope_manifold::io;

/// received data of a stream
pub(super) struct Piece<'a, 'b> {
    pub(super) come: &'a mut stream::Come,
    pub(super) from: Source<'b>,
}

pub(super) enum Source<'b> {
    Hand(io::Input<'b>),
    Kept,
}

impl<'b> Piece<'_, 'b> {
    pub(super) fn front(&mut self) -> &mut [u8] {
        match &mut self.from {
            Source::Hand(came) => came.get_mut(),
            Source::Kept => self.come.front(),
        }
    }

    /// when it arrived, `None` for this pass
    pub(super) fn landed(&self) -> Option<timer::Tick> {
        match &self.from {
            Source::Hand(_) => None,
            Source::Kept => self.come.landed(),
        }
    }

    pub(super) fn is_ended(&self) -> bool {
        self.come.is_ended(match &self.from {
            Source::Hand(came) => came.bytes().len(),
            Source::Kept => 0,
        })
    }

    /// `count` bytes were read; what is left is kept
    pub(super) fn read(self, count: usize, seen: &io::Seen<'_, '_>) -> link::Took {
        match self.from {
            Source::Hand(mut came) => {
                let bytes = came.take(came.bytes().len()).unwrap_or_default();
                self.come.take(count, Some((bytes, (&came, seen))));
            }
            Source::Kept => self.come.take(count, None),
        }
        if self.come.is_over() {
            link::Took::Whole
        } else {
            link::Took::Short
        }
    }
}
