use std::{cell::Cell, convert::Infallible, num, task};

use dope_sys::{
    engine::{
        self, admit,
        ring::{Backend as _, Context},
        shutdown::Shutdown,
    },
    io::{
        reactor::submit::Queue as _,
        request,
        socket::option::tuning::{self, Create as _, Table as _},
    },
    memory::buffer::provided::{self, Context as _},
    ring::{self, ready},
    table::{Retire as _, reclaim},
};
use dope_uring::Backend;
use o3::alloc;
use ready::Ready as _;

use crate::common::{
    cleanup::{Echo, Token},
    receive::Layout,
    ring::try_create,
};

type Ready = <Backend as ring::Source>::Ready<Token, Layout>;
type Storage = <Backend as provided::Source>::Context<Layout>;
type Table = <Backend as tuning::Source>::Table<num::NonZero<u64>, 7>;
type Owner = <Backend as engine::Source<Inputs>>::Backend;
pub enum Inputs {}

impl Context for Inputs {
    type Observation = ();
    type Token = Token;
    type Layout = Layout;
    type Tuning = Table;
}

impl admit::Context for Inputs {
    type Native = Backend;
    type Inputs = Self;
    type Key = num::NonZero<u64>;
    type Failure = Infallible;
}

impl request::Context for Inputs {
    type Target = [u8; 3];
    type Outbound = [u8; 3];
    type Datagram<'d> = Infallible;

    fn datagram<'d>(fd: &Self::Datagram<'d>) -> Self::Target {
        match *fd {}
    }
}

struct View<'a>(&'a Cell<Vec<Option<u64>>>);

impl reclaim::View for View<'_> {
    type Slot = [u8; 3];
    type Flight = u64;
    type Close = Echo;
    type Retire = Echo;

    fn submitted(&self, flight: u64) {
        let mut observed = self.0.take();
        observed.push(Some(flight));
        self.0.set(observed);
    }

    fn commit(self, _: reclaim::Kind<Echo, Echo>) {
        let mut observed = self.0.take();
        observed.push(None);
        self.0.set(observed);
    }
}

pub fn with(run: impl FnOnce(&mut Owner)) {
    use ready::raw::Create as _;
    let table = Table::try_new(num::NonZero::<u32>::MIN.saturating_add(1)).expect("tuning");
    let ring = try_create::<Token, 16, 32>(false).expect("ring");
    let storage = Storage::new(Layout::fixed::<2, 64>()).expect("storage");
    // SAFETY: storage remains owned until this backend completes native shutdown.
    let ready = unsafe { Ready::new(ring, &storage) }.expect("ready");
    let mut backend = Owner::new(ready, table);
    run(&mut backend);
    assert!(backend.try_shutdown(storage).is_ok(), "native shutdown");
}

pub fn occupy(backend: &mut Owner, target: num::NonZero<u64>) -> Option<&mut [libc::c_int; 7]> {
    use tuning::raw::State as _;
    // SAFETY: no tuning SQE is submitted by this fixture; the previous target
    // is cleared before reuse, and the backend keeps this exact pinned array.
    Some(unsafe {
        backend
            .tuning()
            .get(1)?
            .values(target, num::NonZero::<u32>::MIN)
    })
}

pub fn queued(backend: &mut Owner) -> u32 {
    backend.ring().submission().len().get()
}

/// Reserves the one observation allowed by native submit's `FnOnce` callback
/// before retirement can publish any native work.
pub fn try_retire(
    backend: &mut Owner,
    observed: &mut Vec<Option<u64>>,
) -> Result<task::Poll<std::iter::Empty<Infallible>>, alloc::Error> {
    alloc::VecExt::try_reserve(observed, 1)?;
    Ok(backend.retire(
        reclaim::Kind::Close(Echo(1)),
        View(Cell::from_mut(observed)),
    ))
}
