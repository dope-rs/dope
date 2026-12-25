use crate::{
    ask::{self, part},
    file::{self, wires},
};
use dope_sys::ring;
use std::{borrow, cell};

type Asks<S> = ask::Asked<ask::Ask<file::Pool, S, ask::Any>>;

/// packets, each whole, with no end: many may send while one hears
///
/// ```
/// use dope_fiber::file::{Fault, wires::Packets};
///
/// /// whoever pings is answered
/// #[dope_fiber::fiber]
/// async fn echo(tun: &Packets) -> Result<(), Fault> {
///     loop {
///         let packet = tun.recv().await?;
///         tun.send(packet).await?;
///     }
/// }
/// ```
pub struct Packets {
    disk: file::Disk,
    link: wires::Link,
    /// reads that were given up and go on: what they bring is for whoever comes next
    pub(super) late: cell::RefCell<Vec<Asks<file::Page>>>,
}

impl Packets {
    pub(super) const fn new(disk: file::Disk, link: wires::Link) -> Self {
        let late = cell::RefCell::new(Vec::new());
        Self { disk, link, late }
    }

    pub(super) fn next(&self) -> Asks<file::Page> {
        self.disk.read(&self.link.own, ring::raw::NOWHERE, u32::MAX)
    }

    /// the next packet, lent until the next `await`; one that loses a `select` is there for the next
    pub const fn recv(&self) -> ask::Asked<wires::Recv<'_>> {
        let (of, read) = (self, None);
        ask::Asked::new(wires::Recv { of, read })
    }

    /// 64 KB at most
    pub fn send<'b>(
        &self,
        packet: impl Into<borrow::Cow<'b, [u8]>>,
    ) -> part::Values<Asks<file::Text<Vec<u8>>>> {
        let packet = packet.into().into_owned();
        self.disk.write(&self.link.own, ring::raw::NOWHERE, packet)
    }
}
