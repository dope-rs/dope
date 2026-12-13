use std::{marker::PhantomData, num::NonZero, os::fd::BorrowedFd};

use crate::Backend;
use dope_sys::{Errno, io::socket::Socket as _, memory::buffer::Layout};
use o3::{
    alloc,
    base::num::bounded,
    buffer::{bytes::bounded::MAX, storage::provided::native},
};

type Count = bounded::raw::U32<0, { MAX as u32 }>;
type Context<L> = (native::raw::Address, L);

pub struct ReceivePool<L> {
    pub(crate) pool: native::raw::Pool,
    layout: PhantomData<L>,
}

impl<L: Layout> ReceivePool<L> {
    pub(crate) fn try_new(layout: L) -> Result<(Self, Context<L>), alloc::Error> {
        let (pool, address) = native::raw::Pool::try_new(layout.entries(), layout.width())?;
        Ok((
            Self {
                pool,
                layout: PhantomData,
            },
            (address, layout),
        ))
    }

    pub(crate) fn capacity(&self) -> NonZero<u32> {
        self.pool.capacity()
    }

    pub(crate) fn has_free(&self) -> bool {
        self.pool.has_free()
    }

    pub(crate) fn take(&mut self) -> Option<Lease<'_>> {
        Some(Lease(self.pool.take()?))
    }
}

pub(crate) struct Lease<'a>(native::raw::Claim<'a>);

impl Lease<'_> {
    pub(crate) fn receive(
        mut self,
        file: BorrowedFd<'_>,
        datagram: Option<crate::sealed::Datagram>,
    ) -> Result<Option<Buffer>, Errno> {
        let output = self.0.output();
        let len = match datagram {
            Some(ticket) => crate::sealed::datagram(file, output, ticket)?,
            None => {
                let count = Backend::recv_bounded::<Errno>(file, output)?;
                if count.get() == 0 {
                    return Ok(None);
                }
                count
            }
        };
        Ok(Some(Buffer {
            bid: self.0.issue(),
            len,
        }))
    }
}

pub struct Buffer {
    bid: u16,
    len: Count,
}

impl Buffer {
    pub(crate) fn bid(&self) -> u16 {
        self.bid
    }

    pub(crate) fn len(&self) -> Count {
        self.len
    }
}
