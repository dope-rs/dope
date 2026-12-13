use dope_core::driver::schedule::ready::wake::stream;
use dope_core::{
    dope_sys::{io::socket::msg::source, thread::timer},
    driver::schedule::{clock::timer::Exhausted, ready, sequence},
    io::{fd::outbound, socket},
};
use dope_net::{Resource, link::egress::create};
use o3::{
    alloc,
    buffer::{
        pool,
        resident::{AllocError, Reuse, staging},
    },
    depot::{
        heap,
        queue::{resident, tagged},
    },
};

use crate::{
    client::attempt,
    service::{self, health},
};

/// Application construction failure with exact domain categories.
///
/// An unrelated operating-system failure cannot be erased into this type.
#[derive(Debug)]
pub enum Error {
    Config(crate::ConfigError),
    Allocation(alloc::Error),
    Queue(tagged::Error),
    Heap(heap::Error),
    Exhausted(alloc::Exhausted),
    Resident(Reuse),
    Ingress(staging::Error),
    IngressStorage(AllocError),
    Ready(ready::Capacity),
    Wake(resident::Error),
    RootExhausted(sequence::Exhausted),
    Timer(Exhausted),
    Credit(alloc::Error),
    Attempt(attempt::ResizeError),
    Descriptor(outbound::Error),
    Network(dope_net::ConfigError),
    Binding(dope_net::BindingError),
    OrdinaryListener(socket::raw::BindError),
    Stream(stream::Error),
    DatagramSource(source::Error),
    BufferLayout(dope_net::BufferLayout),
    BufferPool(pool::GrowingError),
    Egress(create::Error),
    Service(service::Reconcile),
    Pool(service::Error),
    Retry(health::Error),
    Watchdog(timer::Error),
}

impl From<Resource> for Error {
    fn from(resource: Resource) -> Self {
        match resource {
            Resource::Config(cause) => Self::Network(cause),
            Resource::Descriptor(cause) => Self::Descriptor(cause),
            Resource::Binding(cause) => Self::Binding(cause),
            Resource::BufferLayout(cause) => Self::BufferLayout(cause),
            Resource::Pool(cause) => Self::BufferPool(cause),
            Resource::Allocation(cause) => Self::Allocation(cause),
            Resource::Queue(cause) => Self::Queue(cause.into()),
            Resource::Heap(cause) => Self::Heap(cause),
            Resource::Exhausted(cause) => Self::Exhausted(cause),
            Resource::Credit(cause) => Self::Credit(cause),
            Resource::Egress(cause) => Self::Egress(cause),
        }
    }
}
