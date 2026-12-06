use std::{cell::Cell, convert::Infallible, iter, mem::MaybeUninit, num, task};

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
    ring::{self, create, ready},
    table::{Retire as _, reclaim},
};
use dope_uring::Backend;
use o3::{alloc, mem::slot};
use ready::Ready as _;

use crate::common::{
    cleanup::{Echo, Token},
    ring::try_create,
    storage::Layout,
};

type Ready = <Backend as ring::Source>::Ready<Token, Layout>;
type Storage = <Backend as provided::Source>::Context<Layout>;
type Table = <Backend as tuning::Source>::Table<num::NonZero<u64>, 7>;
type Ring = <Backend as ring::Source>::Ring<Token>;
type Setup = create::Error<
    <Ring as create::Create>::Setup,
    <Ring as create::Create>::Map,
    <Ring as create::Create>::Cleanup,
>;
type ReadyError = ready::Error<
    Ring,
    <Ready as ready::Ready>::Producer,
    <<Ready as ready::Ready>::Producer as provided::Producer>::Error,
    <Ready as ready::Ready>::Registration,
    <Ready as ready::Ready>::Registered,
    <Ready as ready::Ready>::BufferError,
>;
pub enum Error {
    Tuning(alloc::Error),
    Ring(Setup),
    Storage(<Storage as provided::Context>::Error, Ring),
    Ready(ReadyError, Storage),
    Shutdown(<Owner as Shutdown>::State),
}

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
    type Datagram<'d> = Self;
}

impl From<&Inputs> for [u8; 3] {
    fn from(fd: &Inputs) -> Self {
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

impl Inputs {
    pub fn with(
        failed: &mut MaybeUninit<Error>,
        run: impl FnOnce(&mut Owner),
    ) -> Result<(), slot::Occupied<'_, Error>> {
        use ready::raw::Create as _;
        let failed = slot::raw::Vacant::new(failed);
        let table = match Table::try_new(num::NonZero::<u32>::MIN.saturating_add(1)) {
            Ok(table) => table,
            Err(error) => return Err(failed.insert(Error::Tuning(error))),
        };
        let ring = match try_create::<Token, 16, 32>(false) {
            Ok(ring) => ring,
            Err(error) => return Err(failed.insert(Error::Ring(error))),
        };
        let storage = match Storage::new(Layout::fixed::<2, 64>()) {
            Ok(storage) => storage,
            Err(error) => return Err(failed.insert(Error::Storage(error, ring))),
        };
        // SAFETY: storage remains owned until this backend completes native shutdown.
        let ready = match unsafe { Ready::new(ring, &storage) } {
            Ok(ready) => ready,
            Err(error) => return Err(failed.insert(Error::Ready(error, storage))),
        };
        let mut backend = Owner::new(ready, table);
        run(&mut backend);
        backend
            .try_shutdown(storage)
            .map_err(|state| failed.insert(Error::Shutdown(state)))
    }
}

pub trait State {
    fn occupy(&mut self, target: num::NonZero<u64>) -> Option<&mut [libc::c_int; 7]>;
    fn queued(&mut self) -> u32;
    fn try_retire(
        &mut self,
        observed: &mut Vec<Option<u64>>,
    ) -> Result<task::Poll<iter::Empty<Infallible>>, alloc::Error>;
}

impl State for Owner {
    fn occupy(&mut self, target: num::NonZero<u64>) -> Option<&mut [libc::c_int; 7]> {
        use tuning::raw::State as _;
        // SAFETY: no tuning SQE is submitted by this fixture; the previous target
        // is cleared before reuse, and the backend keeps this exact pinned array.
        Some(unsafe {
            self.tuning()
                .get(1)?
                .values(target, num::NonZero::<u32>::MIN)
        })
    }

    fn queued(&mut self) -> u32 {
        self.ring().submission().len().get()
    }

    /// Reserves the one observation allowed by native submit's `FnOnce` callback
    /// before retirement can publish any native work.
    fn try_retire(
        &mut self,
        observed: &mut Vec<Option<u64>>,
    ) -> Result<task::Poll<iter::Empty<Infallible>>, alloc::Error> {
        alloc::VecExt::try_reserve(observed, 1)?;
        Ok(self.retire(
            reclaim::Kind::Close(Echo(1)),
            View(Cell::from_mut(observed)),
        ))
    }
}
