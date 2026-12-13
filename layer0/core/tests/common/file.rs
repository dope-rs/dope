use std::{
    cell::Cell, convert::Infallible, marker::PhantomData, ops::ControlFlow, os::fd::OwnedFd,
    path::Path, pin::Pin,
};

use dope_core::{
    Backend, Errno,
    dope_sys::io::reactor::event::kind,
    driver::route::{self, kind::Any},
    executor,
    io::{
        event::{Dispatch, Selected},
        fd::handles::Descriptor,
        fs::path,
        socket::msg,
        transfer,
    },
};
use dope_sys::io::{
    fd::Fd as _,
    file::{File as _, metadata},
};
use o3::{
    buffer::{self, storage::inline::Bytes},
    mem::{Lease, Rejected, Return, lease::Open},
};

pub struct Buffer<const N: usize, const START: usize>;

impl<const N: usize, const START: usize> Return for Buffer<N, START> {
    type Item = Bytes<N>;

    fn return_item(self, item: Self::Item) {
        assert_eq!(item.len(), START);
    }
}

type Destination<B> = buffer::raw::Output<(Lease<B, Open>, u32)>;

impl<const N: usize, const START: usize> Buffer<N, START> {
    pub fn try_output() -> Result<Destination<Self>, buffer::raw::SizeError> {
        const { assert!(START < N) };
        let mut bytes = Bytes::from([0xa5; N]);
        bytes.truncate(START);
        Destination::try_new(Lease::open(Self, bytes)).map_err(Rejected::discard)
    }
}

#[derive(PartialEq, Eq)]
pub struct Identity(metadata::Identity);

#[derive(Debug)]
pub enum IdentityError {
    Path(path::CopyError),
    Syscall(Errno),
}

impl Identity {
    pub fn open() -> impl Iterator<Item = Self> {
        (0..4096).filter_map(|fd| match Backend::identity::<Errno>(fd) {
            Ok(id) => Some(Self(id)),
            Err(cause) => {
                assert_eq!(cause, Errno::BAD_DESCRIPTOR);
                None
            }
        })
    }

    pub fn has_fd(&self) -> bool {
        Self::open().any(|id| &id == self)
    }

    pub fn try_new(path: &Path) -> Result<Self, IdentityError> {
        use path::CStrExt as _;

        let path = Box::try_copy(path).map_err(IdentityError::Path)?;
        let stat = Backend::stat(&path).map_err(IdentityError::Syscall)?;
        Ok(Self(stat.identity()))
    }
}

pub trait Offer<const N: usize> {
    fn message<'a>(&'a mut self, parts: [&'a [u8]; N]) -> msg::Vectored<'a, N>;
}

impl<const N: usize> Offer<N> for msg::Storage<N> {
    fn message<'a>(&'a mut self, parts: [&'a [u8]; N]) -> msg::Vectored<'a, N> {
        let mut prefix = self.prefix(transfer::Len::MAX);
        for part in parts {
            if prefix.append(part).is_break() {
                break;
            }
        }
        prefix.finish()
    }
}

pub struct Activated<'a, 'd> {
    pub _fd: Descriptor<'d>,
    pub target: route::Operation<'d, route::KeyTag<7>>,
    pub seen: &'a Cell<usize>,
}

impl<'d> executor::Observer<'d> for Activated<'_, 'd> {
    type Scope = Infallible;
    const WAKE: Option<route::Id> = Some(route::Id::fixed::<7>());

    fn wake(this: Pin<&Self>, target: route::Erased<'d, Any>) -> ControlFlow<()> {
        assert!(this.target.matches(target));
        this.seen.set(this.seen.get() + 1);
        ControlFlow::Break(())
    }
}

pub struct Synced<'a, 'd> {
    pub target: route::Operation<'d, route::KeyTag<7>, kind::Sync>,
    pub result: &'a Cell<Option<Result<(), Errno>>>,
    pub count: &'a Cell<usize>,
}

impl<'d> executor::Observer<'d> for Synced<'_, 'd> {
    type Scope = PhantomData<route::KeyTag<7>>;

    fn receive<'event>(
        this: Pin<&Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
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
    pub target: route::Operation<'d, route::KeyTag<7>, kind::Read>,
    pub result: &'a Cell<Option<Result<transfer::Len, Errno>>>,
    pub count: &'a Cell<usize>,
}

impl<'d> executor::Observer<'d> for Read<'_, 'd> {
    type Scope = PhantomData<route::KeyTag<7>>;

    fn receive<'event>(
        this: Pin<&Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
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
    pub target: route::Operation<'d, route::KeyTag<7>, kind::Open>,
    pub result: &'a Cell<Option<Result<OwnedFd, Errno>>>,
    pub count: &'a Cell<usize>,
}

impl<'d> executor::Observer<'d> for Opened<'_, 'd> {
    type Scope = PhantomData<route::KeyTag<7>>;

    fn receive<'event>(
        this: Pin<&Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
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
