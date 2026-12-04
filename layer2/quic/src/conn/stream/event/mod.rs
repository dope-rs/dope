pub(in crate::conn) mod queue;

use o3::base::cell::region::Identity;

use crate::conn::stream::{Event, id};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Item<'conn> {
    Writable,
    Readable {
        id: id::Identity<'conn, 1>,
    },
    Reset {
        id: id::Identity<'conn, 1>,
        error_code: crate::errors::Code,
    },
    Stopped {
        id: id::Identity<'conn, 0>,
        error_code: crate::errors::Code,
    },
}

impl<'conn> Item<'conn> {
    pub(in crate::conn) fn bind(brand: Identity<'conn>, event: Event) -> Self {
        match event {
            Event::Writable => Self::Writable,
            Event::Readable { id } => Self::Readable {
                id: id::Identity::new(brand, id),
            },
            Event::Reset {
                id,
                error_code: code,
            } => Self::Reset {
                id: id::Identity::new(brand, id),
                error_code: code,
            },
            Event::Stopped {
                id,
                error_code: code,
            } => Self::Stopped {
                id: id::Identity::new(brand, id),
                error_code: code,
            },
        }
    }
}
