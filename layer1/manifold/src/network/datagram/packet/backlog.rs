use std::{marker, net};

use o3::{
    alloc,
    base::marker::ThreadBound,
    buffer::resident,
    depot::{capacity, queue::ring},
    mem::Rejected,
};

use crate::network::datagram::{Billed, Native, packet::Dispatch};

/// Bounded custody of original native datagrams awaiting dispatch.
pub struct Backlog<'d, P: resident::Payer> {
    queue: ring::Fifo<(net::SocketAddr, Billed<'d, P>)>,
    thread: marker::PhantomData<ThreadBound>,
}

impl<'d, P: resident::Payer> Backlog<'d, P> {
    pub fn try_new(capacity: capacity::Count) -> Result<Self, alloc::Error> {
        Ok(Self {
            queue: ring::Fifo::try_new(capacity)?,
            thread: marker::PhantomData,
        })
    }

    pub fn try_push<'turn>(
        &mut self,
        source: net::SocketAddr,
        packet: Native<'turn, 'd, P>,
    ) -> Result<(), Rejected<Native<'turn, 'd, P>, ring::Full>> {
        let vacant = match self.queue.try_vacant() {
            Ok(vacant) => vacant,
            Err(cause) => return Err(Rejected::new(packet, cause)),
        };
        vacant.push_back((source, packet.into_inner(Dispatch(()))));
        Ok(())
    }

    pub fn pop_front(&mut self) -> Option<(net::SocketAddr, Native<'_, 'd, P>)> {
        let (source, lease) = self.queue.pop_front()?;
        Some((source, Native::new(lease, Dispatch(()))))
    }

    pub fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    pub fn clear(&mut self) {
        self.queue.clear();
    }
}
