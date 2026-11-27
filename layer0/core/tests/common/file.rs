use std::{mem, path::Path};

use dope_core::{
    driver,
    driver::{retained::flight, route, route::kind},
    io::{fs, socket::msg},
};
use dope_sys::io::socket::msg::{Header, Iovec};
use o3::depot::array;

use crate::common::contract::submit::Error;

pub struct Identity {
    device: u128,
    inode: u128,
}

#[derive(Debug)]
pub enum IdentityError {
    Path(fs::path::CopyError),
    Syscall(Errno),
}

impl Identity {
    pub fn try_new(path: &Path) -> Result<Self, IdentityError> {
        use fs::path::CStrExt as _;

        let path = Box::try_copy(path).map_err(IdentityError::Path)?;
        let mut stat = mem::MaybeUninit::<libc::stat>::uninit();
        // SAFETY: path remains terminated and borrowed, and stat is writable.
        let result = unsafe { libc::stat(path.as_ptr(), stat.as_mut_ptr()) };
        // SAFETY: stat returns zero or -1 with this thread's unchanged errno.
        unsafe {
            dope_sys::kernel::raw::Status::new(result).try_zero::<dope_core::Backend, Errno>()
        }
        .map_err(IdentityError::Syscall)?;
        // SAFETY: successful stat initialized the complete value.
        let stat = unsafe { stat.assume_init() };
        Ok(Self {
            device: stat.st_dev as u128,
            inode: stat.st_ino as u128,
        })
    }
}

impl Inspect for Identity {
    fn contains(&self, fd: libc::c_int) -> bool {
        let mut stat = mem::MaybeUninit::<libc::stat>::uninit();
        // SAFETY: stat points to writable storage and fstat initializes it on success.
        if unsafe { libc::fstat(fd, stat.as_mut_ptr()) } != 0 {
            return false;
        }
        // SAFETY: successful fstat initialized the complete value.
        let stat = unsafe { stat.assume_init() };
        stat.st_dev as u128 == self.device && stat.st_ino as u128 == self.inode
    }
}

use dope_core::Errno;

pub trait Submit<'d> {
    /// # Safety
    /// The exact owner must retain every submitted resource through quiescence.
    unsafe fn submit<'borrow, Tag: route::Tag, C: kind::Flight>(
        &'borrow mut self,
        op: fs::Submission<'borrow, 'd, Tag, C>,
    ) -> Result<(), Error>
    where
        'd: 'borrow;
}

impl<'d> Submit<'d> for driver::Local<'d> {
    unsafe fn submit<'borrow, Tag: route::Tag, C: kind::Flight>(
        &'borrow mut self,
        op: fs::Submission<'borrow, 'd, Tag, C>,
    ) -> Result<(), Error>
    where
        'd: 'borrow,
    {
        let flights = self
            .storage()
            .try_flights(flight::Need::<Tag>::new(flight::Capacity::fixed::<1>()))
            .map_err(Error::Allocation)?;
        let slots = flights.slots();
        // SAFETY: the caller retains every submitted resource under this exact
        // owner through quiescence, including returned failures.
        let flight = unsafe { slots.try_file(&mut *self, op) }.map_err(Error::Submit)?;
        drop(flight);
        Ok(())
    }
}

use std::ops::Range;

/// A consuming fixture supplies its exact descriptor identity predicate.
pub trait Inspect {
    fn contains(&self, fd: std::ffi::c_int) -> bool;

    fn collect(&self, bounds: Range<std::ffi::c_int>) -> Vec<std::ffi::c_int> {
        bounds.filter(|fd| self.contains(*fd)).collect()
    }
}

pub struct Message {
    header: mem::MaybeUninit<Header>,
    iovecs: [mem::MaybeUninit<Iovec>; 5],
}

impl Default for Message {
    fn default() -> Self {
        Self {
            header: mem::MaybeUninit::uninit(),
            iovecs: [
                Iovec::empty(),
                Iovec::from_slice(b"ab"),
                Iovec::empty(),
                Iovec::from_slice(b"cdef"),
                Iovec::empty(),
            ]
            .map(mem::MaybeUninit::new),
        }
    }
}

impl Message {
    pub fn view(&mut self) -> msg::Vectored<'_, 5> {
        use dope_core::io::{socket::msg::raw::Vectored as _, transfer};

        // SAFETY: the five owned descriptors point to static bytes whose sum
        // is exactly six; this borrow fixes their header and storage in place.
        unsafe {
            (
                &mut self.header,
                &self.iovecs,
                array::Len::MAX,
                transfer::Len::fixed::<6>(),
            )
                .retain()
        }
    }
}

pub fn cleanup(result: Result<(), dope_test::harness::support::file::Error>) {
    result.expect("fixture directory cleanup");
}

pub struct Flushed;

impl<'d> dope_core::executor::boot::Root<'d> for Flushed {
    type Output = ();

    fn poll(
        self,
        _: dope_core::executor::boot::Context<'_, 'd>,
    ) -> dope_core::executor::boot::Poll<Self, ()> {
        dope_core::executor::boot::Poll::Ready(())
    }

    fn cancel(self) {}
}

pub struct Activated<'a, 'd> {
    pub _fd: dope_core::io::fd::handles::Descriptor<'d>,
    pub target: route::Operation<'d, route::KeyTag<7>>,
    pub seen: &'a std::cell::Cell<usize>,
}

impl<'d> dope_core::executor::raw::Layout<'d> for Activated<'_, 'd> {
    type Scope = std::marker::PhantomData<route::KeyTag<7>>;
    type ParkPlan = ();
}

// SAFETY: the exact descriptor and target stay owned until the installed
// application has quiesced. Only its declared route records activation.
unsafe impl<'d> dope_core::executor::raw::App<'d> for Activated<'_, 'd> {
    const ROUTES: driver::settings::Routes =
        driver::settings::Routes::singleton::<route::KeyTag<7>>();
    const DISPATCH_ROUTES: driver::settings::Routes = driver::settings::Routes::EMPTY;
    const WAKE_ROUTES: driver::settings::Routes = Self::ROUTES;

    unsafe fn activate<'app, 'driver, 'turn>(
        this: std::pin::Pin<&'app mut Self>,
        target: route::Erased<'d, kind::Any>,
        _: driver::schedule::Turn<'turn, 'd>,
        _: &'driver mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) -> bool
    where
        'd: 'driver + 'turn,
    {
        assert!(this.target.matches(target));
        this.seen.set(this.seen.get() + 1);
        true
    }
}

pub struct Synced<'a, 'd> {
    pub file: std::os::fd::BorrowedFd<'a>,
    pub target: route::Operation<'d, route::KeyTag<7>, kind::Sync>,
    pub result: &'a std::cell::Cell<Option<Result<(), Errno>>>,
    pub count: &'a std::cell::Cell<usize>,
}

impl<'d> dope_core::executor::raw::Layout<'d> for Synced<'_, 'd> {
    type Scope = std::marker::PhantomData<route::KeyTag<7>>;
    type ParkPlan = ();
}

// SAFETY: the exact file descriptor remains borrowed through this owner's
// native completion and final quiescence.
unsafe impl<'d> dope_core::executor::raw::App<'d> for Synced<'_, 'd> {
    const ROUTES: driver::settings::Routes =
        driver::settings::Routes::singleton::<route::KeyTag<7>>();

    fn dispatch<'event>(
        this: std::pin::Pin<&mut Self>,
        event: dope_core::executor::raw::Dispatch<'event, 'd, Self::Scope>,
        _: driver::schedule::Turn<'_, 'd>,
        _: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) -> std::ops::ControlFlow<dope_core::executor::raw::Dispatch<'event, 'd, Self::Scope>> {
        let member = match event.select() {
            dope_core::io::event::Selected::Sync(member) => member,
            other => return std::ops::ControlFlow::Break(other.into_dispatch()),
        };
        assert!(this.target.matches(member.get().token()));
        assert!(this.result.replace(Some(member.get().outcome())).is_none());
        this.count.set(this.count.get() + 1);
        std::ops::ControlFlow::Continue(())
    }
}

pub struct Read<'a, 'd> {
    pub file: std::os::fd::BorrowedFd<'a>,
    pub output: &'a mut [mem::MaybeUninit<u8>],
    pub target: route::Operation<'d, route::KeyTag<7>, kind::Read>,
    pub result: &'a std::cell::Cell<Option<Result<dope_core::io::transfer::Len, Errno>>>,
    pub count: &'a std::cell::Cell<usize>,
}

impl<'d> dope_core::executor::raw::Layout<'d> for Read<'_, 'd> {
    type Scope = std::marker::PhantomData<route::KeyTag<7>>;
    type ParkPlan = ();
}

// SAFETY: both the descriptor and exclusive output borrow remain installed
// until the native read has completed and the executor has quiesced.
unsafe impl<'d> dope_core::executor::raw::App<'d> for Read<'_, 'd> {
    const ROUTES: driver::settings::Routes =
        driver::settings::Routes::singleton::<route::KeyTag<7>>();

    fn dispatch<'event>(
        this: std::pin::Pin<&mut Self>,
        event: dope_core::executor::raw::Dispatch<'event, 'd, Self::Scope>,
        _: driver::schedule::Turn<'_, 'd>,
        _: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) -> std::ops::ControlFlow<dope_core::executor::raw::Dispatch<'event, 'd, Self::Scope>> {
        let member = match event.select() {
            dope_core::io::event::Selected::Read(member) => member,
            other => return std::ops::ControlFlow::Break(other.into_dispatch()),
        };
        assert!(this.target.matches(member.get().token()));
        assert!(this.result.replace(Some(member.get().outcome())).is_none());
        this.count.set(this.count.get() + 1);
        std::ops::ControlFlow::Continue(())
    }
}

pub struct Opened<'a, 'd> {
    pub request: &'a fs::OpenRequest,
    pub target: route::Operation<'d, route::KeyTag<7>, kind::Open>,
    pub result: &'a std::cell::Cell<Option<dope_core::io::event::file::open::Outcome>>,
    pub count: &'a std::cell::Cell<usize>,
}

impl<'d> dope_core::executor::raw::Layout<'d> for Opened<'_, 'd> {
    type Scope = std::marker::PhantomData<route::KeyTag<7>>;
    type ParkPlan = ();
}

// SAFETY: the exact directory/path request remains borrowed by its installed
// owner through native completion and final quiescence.
unsafe impl<'d> dope_core::executor::raw::App<'d> for Opened<'_, 'd> {
    const ROUTES: driver::settings::Routes =
        driver::settings::Routes::singleton::<route::KeyTag<7>>();

    fn dispatch<'event>(
        this: std::pin::Pin<&mut Self>,
        event: dope_core::executor::raw::Dispatch<'event, 'd, Self::Scope>,
        _: driver::schedule::Turn<'_, 'd>,
        _: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) -> std::ops::ControlFlow<dope_core::executor::raw::Dispatch<'event, 'd, Self::Scope>> {
        let member = match event.select() {
            dope_core::io::event::Selected::Open(member) => member,
            other => return std::ops::ControlFlow::Break(other.into_dispatch()),
        };
        assert!(this.target.matches(member.get().token()));
        let (done, _) = member.take();
        assert!(this.result.replace(Some(done.into_parts().1)).is_none());
        this.count.set(this.count.get() + 1);
        std::ops::ControlFlow::Continue(())
    }
}
