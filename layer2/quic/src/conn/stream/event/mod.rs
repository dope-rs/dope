pub(in crate::conn) mod queue;

use crate::runtime::brand;

use std::mem;

use crate::conn::stream::{Event, id};
use crate::{conn, stream};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Item<'conn> {
    Writable,
    Readable {
        id: id::Receive<'conn>,
    },
    Reset {
        id: id::Receive<'conn>,
        error_code: crate::errors::Code,
    },
    Stopped {
        id: id::Send<'conn>,
        error_code: crate::errors::Code,
    },
}

impl<'conn> Item<'conn> {
    fn bind(brand: brand::Token<'conn>, event: Event) -> Self {
        match event {
            Event::Writable => Self::Writable,
            Event::Readable { id } => Self::Readable {
                id: id::Receive::new(brand, id),
            },
            Event::Reset {
                id,
                error_code: code,
            } => Self::Reset {
                id: id::Receive::new(brand, id),
                error_code: code,
            },
            Event::Stopped {
                id,
                error_code: code,
            } => Self::Stopped {
                id: id::Send::new(brand, id),
                error_code: code,
            },
        }
    }
}

/// Scoped stream event queue.
#[repr(transparent)]
pub struct Queue<
    'access,
    'conn,
    'd,
    const DOMAIN: u8,
    B: stream::Recv,
    const RECONCILE: bool,
> {
    connection: &'access mut conn::Machine<'d, DOMAIN, B>,
    brand: brand::Token<'conn>,
}

impl<'conn, 'd, const DOMAIN: u8, B: stream::Recv, const RECONCILE: bool>
    Queue<'_, 'conn, 'd, DOMAIN, B, RECONCILE>
{
    pub(super) fn new<'access>(
        conn: &'access mut conn::Machine<'d, DOMAIN, B>,
        brand: brand::Token<'conn>,
    ) -> Queue<'access, 'conn, 'd, DOMAIN, B, RECONCILE> {
        Queue {
            connection: conn,
            brand,
        }
    }

    pub fn poll(&mut self) -> Option<Item<'conn>> {
        if self.connection.is_closing() {
            return None;
        }
        let event = self
            .connection
            .streams
            .poll_event()
            .map(|event| Item::bind(self.brand, event));
        if event.is_some() {
            self.connection.record::<RECONCILE>(conn::Effects::NOTIFY);
        }
        event
    }
}

const _: () = {
    assert!(
        mem::size_of::<Queue<'static, 'static, 'static, 0, Vec<u8>, false>>()
            == mem::size_of::<&mut conn::Machine<'static, 0, Vec<u8>>>()
    );
};
