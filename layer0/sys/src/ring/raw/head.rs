use crate::ring;

/// the oldest return not yet taken
#[must_use]
pub struct Head<'q> {
    pub(super) row: ring::raw::Return,
    pub(super) queues: &'q mut ring::raw::Queues,
}

impl<'q> Head<'q> {
    pub fn take(self) -> (ring::raw::Return, ring::raw::Entries<'q>) {
        use crate::ring::raw::LENT;
        let Self { row, queues } = self;
        if row.word & LENT != 0 {
            queues.lent -= 1;
        }
        queues.returns.step();
        (row, ring::raw::Entries(queues))
    }
}

impl AsRef<ring::raw::Return> for Head<'_> {
    fn as_ref(&self) -> &ring::raw::Return {
        &self.row
    }
}

const _: () = assert!(size_of::<Head<'_>>() == 24);
