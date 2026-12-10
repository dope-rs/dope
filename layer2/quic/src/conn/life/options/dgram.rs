use o3::base::num::bounded;

use crate::conn;
use crate::conn::life::options::{Field, Invalid};

pub struct Dgram {
    pub pending: usize,
    pub incoming: usize,
}

type Capacity = bounded::Usize<{ conn::MAX_QUEUE_CAPACITY }>;

#[derive(Clone, Copy)]
pub(in crate::conn) struct Datagrams {
    pending: Capacity,
    incoming: Capacity,
}

impl Dgram {
    pub(super) const DEFAULT: Self = Self {
        pending: 1024,
        incoming: 1024,
    };

    pub(super) const fn try_prove(self) -> Result<Datagrams, Invalid> {
        let Ok(pending) = Capacity::ZERO.try_add(self.pending) else {
            return Err(Invalid::new(
                Field::PendingDatagrams,
                self.pending as u64,
                0,
                conn::MAX_QUEUE_CAPACITY as u64,
            ));
        };
        let Ok(incoming) = Capacity::ZERO.try_add(self.incoming) else {
            return Err(Invalid::new(
                Field::IncomingDatagrams,
                self.incoming as u64,
                0,
                conn::MAX_QUEUE_CAPACITY as u64,
            ));
        };
        Ok(Datagrams { pending, incoming })
    }
}

impl Datagrams {
    pub(in crate::conn) const fn pending(&self) -> Capacity {
        self.pending
    }

    pub(in crate::conn) const fn incoming(&self) -> Capacity {
        self.incoming
    }

    pub(super) const fn into_draft(self) -> Dgram {
        Dgram {
            pending: self.pending.get(),
            incoming: self.incoming.get(),
        }
    }
}

impl Default for Dgram {
    fn default() -> Self {
        Self::DEFAULT
    }
}

const _: () = {
    assert!(std::mem::size_of::<Capacity>() == std::mem::size_of::<usize>());
    assert!(std::mem::size_of::<Datagrams>() == std::mem::size_of::<Dgram>());
};
