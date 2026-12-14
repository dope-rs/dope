use dope_core::dope_sys::io::reactor::event::Report;
use dope_core::io::event::{Control, Dispatch, Selected};
use std::{cell::Cell, marker::PhantomData, ops::ControlFlow, pin::Pin};

use dope_core::{
    Errno,
    driver::{
        self,
        life::{self, finish::Finish},
        route::{
            self, KeyTag,
            indices::{Edge, SlotIndex},
            table::{self, conn},
        },
        schedule::Turn,
        settings,
    },
    executor::{self, session::Permit},
    io::{fd::outbound::Reserved, socket},
};
use dope_manifold::network::conn::oneshot;
use dope_net::Resource;
use o3::{
    base::num::Epoch,
    buffer::storage::Shared,
    depot::{map, queue::indexed::lanes::entry},
};

use crate::common::{Reported, manifold::listener::terminal::Pressure};

type Slots<'d, A> = oneshot::raw::Pool<'d, KeyTag<23>, A, socket::Inet, Shared>;

const MAX: u32 = route::SLOT_MASK as u32;

pub struct Fixture<'d> {
    requests: entry::raw::Registry<Shared, (), (), MAX>,
    pub held: Reserved<'d, KeyTag<23>>,
}

impl<'d> Fixture<'d> {
    pub fn try_new<A: 'd, const COUNT: usize, const N: usize>(
        driver: &mut driver::Local<'d>,
        files: table::Capacity,
    ) -> Result<(Self, Slots<'d, A>), Resource> {
        let held = Reserved::try_new(driver, files).map_err(Resource::Descriptor)?;
        let base = Edge::from(conn::Capacity::fixed::<1>());
        let pool = Slots::prepare(base, conn::Capacity::fixed::<COUNT>().into(), driver)?;
        let requests =
            entry::raw::Registry::try_new(map::Plan::fixed::<N>()).map_err(Resource::Allocation)?;
        Ok((Self { requests, held }, pool))
    }

    pub fn offer(
        &self,
        index: SlotIndex,
        payload: Shared,
    ) -> Option<entry::raw::Offer<'_, Shared, (), (), MAX>> {
        let key = entry::raw::Stamp(index.index(), Epoch::INITIAL);
        assert!(self.requests.enqueue(key, payload, ()).is_ok());
        self.requests.offer()
    }
}

pub struct Owner<'a, 'd> {
    pub pool: &'a mut Slots<'d, u16>,
    pub released: &'a mut usize,
}

impl<'d> executor::Observer<'d> for Owner<'_, 'd> {
    type Scope = PhantomData<KeyTag<23>>;

    fn finished(this: Pin<&mut Self>, finish: &mut Finish<'_, 'd, impl Report<Event = Reported>>) {
        let this = this.get_mut();
        let mut cursor = 0;
        while this.pool.finish_next(&mut cursor, finish).is_some() {
            *this.released += 1;
        }
    }
}

pub struct Failure<'a, 'd> {
    pub pool: &'a mut Slots<'d, ()>,
    pub observed: &'a Cell<Option<Result<(), oneshot::Error>>>,
    pub full: bool,
}

impl<'d> executor::raw::Layout<'d> for Failure<'_, 'd> {
    type Scope = PhantomData<KeyTag<23>>;
    type ParkPlan = ();
}

// SAFETY: this exact pool retains its address and payload through terminal
// completion; native quiescence precedes finish consuming any remaining owner.
unsafe impl<'d> executor::raw::App<'d> for Failure<'_, 'd> {
    type Access = ();
    const ROUTES: settings::Routes = settings::Routes::singleton::<KeyTag<23>>();

    fn dispatch<'event, 'i>(
        this: Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = Reported>>,
        _: Permit<'i, 'd>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>>
    where
        Self: 'i,
    {
        let this = this.get_mut();
        let event = event.select();
        if let Selected::RecvControl(ref done) = event
            && matches!(done.get().data(), Control::Cancelled)
        {
            let done = done.get();
            driver.received(done.token(), done.flow(), Err(Errno::CANCELED));
            return ControlFlow::Continue(());
        }
        if this.full && matches!(&event, Selected::Socket(_)) {
            let filled = Pressure::fill::<KeyTag<23>>(driver.context());
            assert!(filled.is_ok(), "{filled:?}");
        }
        // SAFETY: this installed owner retains the original pool through finish.
        let mut io = unsafe { oneshot::raw::Io::new(this.pool, &mut *driver) };
        let progress = match event {
            Selected::Socket(done) => io.socket(done.into_slot()),
            Selected::Connect(done) => match io.connect(done) {
                Ok(progress) => progress,
                Err(done) => return ControlFlow::Break(done.dispatch()),
            },
            other => return ControlFlow::Break(other.dispatch()),
        };
        let progress = if this.full {
            assert!(matches!(progress, oneshot::Progress::Pending) && this.pool.has_retries());
            this.pool.try_cancel(SlotIndex::ZERO, driver)
        } else {
            Ok(progress)
        };
        assert!(progress.is_ok(), "{:?}", progress.as_ref().err());
        if let Ok(oneshot::Progress::Complete { result, .. }) = progress {
            assert!(!this.pool.has_io() && !this.pool.has_retries());
            assert!(this.pool.earliest().is_none());
            assert!(this.observed.replace(Some(result)).is_none());
        }
        ControlFlow::Continue(())
    }

    fn finish(
        this: Pin<&mut Self>,
        _: life::Install<'_, 'd>,
        finish: &mut Finish<'_, 'd, impl Report<Event = Reported>>,
    ) {
        let this = this.get_mut();
        let mut cursor = 0;
        while this.pool.finish_next(&mut cursor, finish).is_some() {}
    }
}
