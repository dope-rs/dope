use std::{
    cell::Cell, convert::Infallible, ops::ControlFlow, path::Path, pin::Pin, time::Duration,
};

use dope_core::{
    Backend, Errno,
    driver::{
        life,
        retained::flight,
        route::{self, indices::SlotIndex, kind::Any},
        schedule,
    },
    executor::{
        self, drive,
        session::{self, PROPAGATE, Permit},
    },
    io::{
        fd::handles::Descriptor,
        fs::{self, path},
        socket::msg,
        transfer,
    },
};
use dope_sys::io::{
    fd::Fd as _,
    file::{File as _, metadata},
    reactor::event::Report,
};
use dope_test::setup::support::Targets as _;
use o3::{alloc, mem::slot::Borrow};

use crate::common::driver::Native as _;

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

pub struct Opens<'a, 'd> {
    requests: Cell<Option<&'a mut [fs::OpenRequest]>>,
    slots: flight::raw::Slots<'d, route::KeyTag<7>>,
}

impl Opens<'_, '_> {
    pub fn try_drain<R: Report<Event = crate::common::Reported>, const N: usize>(
        core: &mut life::Core<'_, '_, (), R>,
        requests: &mut [fs::OpenRequest; N],
        observe: Option<&Path>,
    ) -> Result<(), alloc::Error> {
        let start = core.driver_ref().clock().now().into();
        let batch = Opens {
            requests: Cell::new(Some(requests)),
            slots: core.driver().try_slots::<route::KeyTag<7>, N>()?,
        };
        let result = PROPAGATE.run(core, batch, (start, Duration::ZERO), |app| {
            app.turn(())?.wait((), Duration::from_secs(1))?;
            if let Some(path) = observe {
                assert!(Identity::try_new(path).is_ok_and(|file| file.has_fd()));
            }
            Ok::<_, drive::Error>(())
        });
        assert!(matches!(
            result,
            Err(session::Error::Quiesce {
                drive: drive::Error::QuiescenceTimeout,
                disarm: None,
                output: Ok(())
            })
        ));
        Ok(())
    }
}

impl<'d> executor::Observer<'d> for Opens<'_, 'd> {
    type Scope = Infallible;
    const PARK: bool = true;

    fn parked<'i>(
        this: Pin<&Self>,
        _: schedule::Turn<'_, 'd>,
        life: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
        permit: Permit<'i, 'd>,
    ) where
        Self: 'i,
    {
        let Some(requests) = this.requests.take() else {
            return;
        };
        let driver = life.context();
        for (index, request) in requests.iter_mut().enumerate() {
            let target = driver
                .driver_ref()
                .tuned_target::<route::KeyTag<7>>(SlotIndex::from(index as u16));
            let route = (&this.slots, target);
            let result = fs::Request::try_submit(
                driver,
                Borrow::new(request),
                permit,
                route,
                route,
                route,
                |request| fs::Request::Open(request),
            );
            assert!(matches!(result, Ok(fs::Submitted::Open(_))));
        }
    }
}
