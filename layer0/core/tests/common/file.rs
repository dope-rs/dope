use dope_core::io::event::Dispatch;
use dope_core::{
    dope_sys::io::reactor::event::{Report, kind},
    driver::route::kind::Any,
};
use std::{
    cell::Cell,
    io,
    marker::PhantomData,
    mem,
    os::fd::{BorrowedFd, OwnedFd},
    path::Path,
    pin::Pin,
};

use dope_core::{
    Backend,
    driver::{life::Lifecycle, route, schedule, settings},
    executor,
    io::{
        event::Selected,
        fd::handles::Descriptor,
        fs::{self, path},
        socket::msg,
        transfer,
    },
};
use dope_sys::kernel;
use o3::depot::array;

pub struct Identity {
    device: u128,
    inode: u128,
}

#[derive(Debug)]
pub enum IdentityError {
    Path(path::CopyError),
    Syscall(Errno),
}

impl Identity {
    pub fn has_fd(&self) -> bool {
        (0..4096).any(|fd| self.contains(fd))
    }

    pub fn try_new(path: &Path) -> Result<Self, IdentityError> {
        use fs::path::CStrExt as _;

        let path = Box::try_copy(path).map_err(IdentityError::Path)?;
        let mut stat = mem::MaybeUninit::<libc::stat>::uninit();
        // SAFETY: path remains terminated and borrowed, and stat is writable.
        let result = unsafe { libc::stat(path.as_ptr(), stat.as_mut_ptr()) };
        // SAFETY: stat returns zero or -1 with this thread's unchanged errno.
        unsafe { kernel::raw::Status::new(result).try_zero::<Backend, Errno>() }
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

use std::ops::{ControlFlow, Range};

/// A consuming fixture supplies its exact descriptor identity predicate.
pub trait Inspect {
    fn contains(&self, fd: libc::c_int) -> bool;

    fn collect(&self, bounds: Range<libc::c_int>) -> Vec<libc::c_int> {
        bounds.filter(|fd| self.contains(*fd)).collect()
    }
}

pub struct Offer<'a> {
    pub chunks: Option<&'a [&'a [u8]]>,
    pub result: Result<usize, io::ErrorKind>,
}

impl io::Write for Offer<'_> {
    fn write(&mut self, _: &[u8]) -> io::Result<usize> {
        unreachable!("scalar")
    }

    fn write_vectored(&mut self, slices: &[io::IoSlice<'_>]) -> io::Result<usize> {
        let Some(chunks) = self.chunks.take() else {
            unreachable!("repeated")
        };
        assert!(
            slices
                .iter()
                .map(|slice| &slice[..])
                .eq(chunks.iter().copied())
        );
        self.result.map_err(io::Error::from)
    }

    fn flush(&mut self) -> io::Result<()> {
        unreachable!("flush")
    }
}

impl Offer<'_> {
    pub fn message<'a, const N: usize>(
        storage: &'a mut msg::raw::Storage<N>,
        parts: [&'a [u8]; N],
    ) -> msg::Vectored<'a, N> {
        use o3::buffer::raw::Scatter as _;
        let mut count = array::Len::ZERO;
        let mut bytes = 0;
        for mut part in parts {
            if let Some(chunk) = part.take_bytes(usize::MAX).next() {
                let Some(slot) = count.vacancy() else {
                    unreachable!("capacity")
                };
                bytes += chunk.bytes().len();
                count = storage.insert(slot, chunk);
            }
        }
        let Ok(bytes) = transfer::Len::try_new(bytes) else {
            unreachable!("length")
        };
        // SAFETY: insert wrote this prefix; every chunk borrows one of the retained parts.
        unsafe { storage.retain(count, bytes) }
    }
}

pub struct Activated<'a, 'd> {
    pub _fd: Descriptor<'d>,
    pub target: route::Operation<'d, route::KeyTag<7>>,
    pub seen: &'a Cell<usize>,
}

impl<'d> executor::raw::Layout<'d> for Activated<'_, 'd> {
    type Scope = PhantomData<route::KeyTag<7>>;
    type ParkPlan = ();
}

// SAFETY: the exact descriptor and target stay owned until the installed
// application has quiesced. Only its declared route records activation.
unsafe impl<'d> executor::raw::App<'d> for Activated<'_, 'd> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<route::KeyTag<7>>();
    const DISPATCH_ROUTES: settings::Routes = settings::Routes::EMPTY;
    const WAKE_ROUTES: settings::Routes = Self::ROUTES;

    unsafe fn activate<'app, 'driver, 'turn>(
        this: Pin<&'app mut Self>,
        target: route::Erased<'d, Any>,
        _: schedule::Turn<'turn, 'd>,
        _: &'driver mut Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<()>
    where
        'd: 'driver + 'turn,
    {
        assert!(this.target.matches(target));
        this.seen.set(this.seen.get() + 1);
        ControlFlow::Break(())
    }
}

pub struct Synced<'a, 'd> {
    pub file: BorrowedFd<'a>,
    pub target: route::Operation<'d, route::KeyTag<7>, kind::Sync>,
    pub result: &'a Cell<Option<Result<(), Errno>>>,
    pub count: &'a Cell<usize>,
}

impl<'d> executor::raw::Layout<'d> for Synced<'_, 'd> {
    type Scope = PhantomData<route::KeyTag<7>>;
    type ParkPlan = ();
}

// SAFETY: the exact file descriptor remains borrowed through this owner's
// native completion and final quiescence.
unsafe impl<'d> executor::raw::App<'d> for Synced<'_, 'd> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<route::KeyTag<7>>();

    fn dispatch<'event>(
        this: Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        _: &mut Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        let member = match event.select() {
            Selected::Sync(member) => member,
            other => return ControlFlow::Break(other.dispatch()),
        };
        assert!(this.target.matches(member.get().token()));
        assert!(this.result.replace(Some(member.get().outcome())).is_none());
        this.count.set(this.count.get() + 1);
        ControlFlow::Continue(())
    }
}

pub struct Read<'a, 'd> {
    pub file: BorrowedFd<'a>,
    pub output: &'a mut [mem::MaybeUninit<u8>],
    pub target: route::Operation<'d, route::KeyTag<7>, kind::Read>,
    pub result: &'a Cell<Option<Result<transfer::Len, Errno>>>,
    pub count: &'a Cell<usize>,
}

impl<'d> executor::raw::Layout<'d> for Read<'_, 'd> {
    type Scope = PhantomData<route::KeyTag<7>>;
    type ParkPlan = ();
}

// SAFETY: both the descriptor and exclusive output borrow remain installed
// until the native read has completed and the executor has quiesced.
unsafe impl<'d> executor::raw::App<'d> for Read<'_, 'd> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<route::KeyTag<7>>();

    fn dispatch<'event>(
        this: Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        _: &mut Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        let member = match event.select() {
            Selected::Read(member) => member,
            other => return ControlFlow::Break(other.dispatch()),
        };
        assert!(this.target.matches(member.get().token()));
        assert!(this.result.replace(Some(member.get().outcome())).is_none());
        this.count.set(this.count.get() + 1);
        ControlFlow::Continue(())
    }
}

pub struct Opened<'a, 'd> {
    pub request: &'a fs::raw::OpenRequest,
    pub target: route::Operation<'d, route::KeyTag<7>, kind::Open>,
    pub result: &'a Cell<Option<Result<OwnedFd, Errno>>>,
    pub count: &'a Cell<usize>,
}

impl<'d> executor::raw::Layout<'d> for Opened<'_, 'd> {
    type Scope = PhantomData<route::KeyTag<7>>;
    type ParkPlan = ();
}

// SAFETY: the exact directory/path request remains borrowed by its installed
// owner through native completion and final quiescence.
unsafe impl<'d> executor::raw::App<'d> for Opened<'_, 'd> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<route::KeyTag<7>>();

    fn dispatch<'event>(
        this: Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        _: &mut Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        let member = match event.select() {
            Selected::Open(member) => member,
            other => return ControlFlow::Break(other.dispatch()),
        };
        assert!(this.target.matches(member.get().token()));
        let (done, _) = member.take();
        assert!(this.result.replace(Some(done.into_parts().1)).is_none());
        this.count.set(this.count.get() + 1);
        ControlFlow::Continue(())
    }
}
