use dope::core::dope_sys::io::reactor::event::{Kind, Report};
use std::{
    cell::Cell,
    mem,
    ops::ControlFlow,
    os::fd::{AsRawFd as _, RawFd},
    pin::Pin,
};

use dope::{
    core::{
        Backend, Errno,
        dope_sys::kernel,
        driver::{
            life::{self, finish},
            route, schedule, settings,
        },
        executor,
        io::{event::Dispatch, fs},
    },
    manifold::file::read,
};
use o3::{
    buffer::{
        self, resident, storage,
        write::{Commit, SpareExt},
    },
    mem::Return,
};

pub struct Capture<'a, 'd>(pub &'a Cell<Option<storage::Owned<resident::Budget<'d>>>>);

impl<'d> Return for Capture<'_, 'd> {
    type Item = storage::Owned<resident::Budget<'d>>;

    fn return_item(self, mut item: Self::Item) {
        buffer::raw::Target::truncate(&mut item, 0);
        let mut spare = SpareExt::spare(&mut item);
        spare.fill(0);
        Commit::commit(spare);
        self.0.set(Some(item));
    }
}

pub struct Profile;

fn identity(fd: RawFd) -> Result<(u128, u128), Errno> {
    let mut stat = mem::MaybeUninit::<libc::stat>::uninit();
    // SAFETY: fstat accepts a numeric descriptor, including a closed or reused
    // one, and writes only this complete native stat storage on success.
    if unsafe { libc::fstat(fd, stat.as_mut_ptr()) } != 0 {
        // SAFETY: the failed native call left this thread's errno unchanged.
        return Err(unsafe { kernel::raw::Code::last::<Backend>() }.into());
    }
    // SAFETY: successful fstat initialized the complete native value.
    let stat = unsafe { stat.assume_init() };
    Ok((stat.st_dev as u128, stat.st_ino as u128))
}

impl settings::Profile for Profile {
    const QUEUES: settings::QueueLayout = settings::QueueLayout::fixed::<64, 128>();
    const SCHEDULER: settings::Schedule = settings::Schedule::fixed::<16, 1>();
    const RECEIVE: settings::Receive = settings::Receive::fixed::<2, 4096>();
}

type Ticket<'p, 'd> = read::Ticket<'p, 'd, fs::raw::OpenRequest>;

pub enum Completion<'a, 'p, 'd> {
    Read(&'a Cell<bool>),
    Open(&'a Cell<Option<Ticket<'p, 'd>>>, &'a Cell<bool>),
    None,
}

/// Observes the actual installed owner after submission, before the next CQ drain.
#[pin_project::pin_project]
pub struct Observed<'a, 'p, 'd, M> {
    #[pin]
    pub reader: M,
    pub submitted: &'a Cell<bool>,
    pub completion: Completion<'a, 'p, 'd>,
}

impl<'p, 'd, ID: route::Identity, R: Return<Item: buffer::raw::Target>> executor::raw::Layout<'d>
    for Observed<'_, 'p, 'd, read::Reader<'p, 'd, ID, R>>
{
    type Scope = <read::Reader<'p, 'd, ID, R> as executor::raw::Layout<'d>>::Scope;
    type ParkPlan = ();
}

// SAFETY: every operation preserves the same installed owner and its loans.
// The observation only reads its existing lifecycle capability.
unsafe impl<'p, 'd, ID: route::Identity, R: Return<Item: buffer::raw::Target>>
    executor::raw::App<'d> for Observed<'_, 'p, 'd, read::Reader<'p, 'd, ID, R>>
{
    const ROUTES: settings::Routes =
        <read::Reader<'p, 'd, ID, R> as executor::raw::App<'d>>::ROUTES;
    const PARK: bool = true;

    fn install(app: Pin<&mut Self>, install: life::Install<'_, 'd>) {
        executor::raw::App::install(app.project().reader, install);
    }

    unsafe fn park<'app, 'driver, 'turn>(
        mut app: Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) where
        'd: 'driver + 'turn,
    {
        // SAFETY: projection retains the exact installed owner and its loans.
        unsafe { executor::raw::App::park(app.as_mut().project().reader, turn, &mut *driver) };
        let this = app.as_ref().project_ref();
        let mut waits = schedule::Waits::new();
        let context = driver.context();
        if executor::raw::App::progress::<false>(
            this.reader,
            executor::raw::Progress::new(context.regions(), context.driver_ref().clock()),
            Some(&mut waits),
        )
        .is_continue()
            && waits.as_ref().is_some()
        {
            this.submitted.set(true);
        }
    }

    fn shutdown(
        app: Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) {
        executor::raw::App::shutdown(app.project().reader, turn, driver);
    }

    fn progress<const STOP: bool>(
        app: Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        executor::raw::App::progress::<STOP>(app.project_ref().reader, view, state)
    }

    fn finish(
        app: Pin<&mut Self>,
        install: life::Install<'_, 'd>,
        finish: &mut finish::Finish<'_, 'd, impl Report<Event = crate::common::Reported>>,
    ) {
        executor::raw::App::finish(app.project().reader, install, finish);
    }

    fn dispatch<'event>(
        owner: Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        let this = owner.project();
        let kind = event.as_ref();
        let retired = match (kind, this.completion) {
            (Kind::Read(done), Completion::Read(finished)) if done.outcome().is_ok() => {
                finished.set(true);
                None
            }
            (Kind::Open(done), Completion::Open(ticket, stopped))
                if let Ok(fd) = done.value()
                    && let Some(slot) = ticket.take() =>
            {
                drop(slot);
                stopped.set(true);
                let fd = fd.as_raw_fd();
                Some((fd, identity(fd)))
            }
            _ => None,
        };
        let result = executor::raw::App::dispatch(this.reader, event, turn, driver);
        if let Some((fd, before)) = retired {
            let after = identity(fd);
            assert!(
                result.is_continue()
                    && match (before, after) {
                        (Ok(_), Err(Errno::BAD_DESCRIPTOR)) => true,
                        (Ok(before), Ok(after)) => before != after,
                        _ => false,
                    },
                "successful Open must own a live descriptor before dispatch and release it: {before:?} -> {after:?}"
            );
        }
        result
    }
}
