use dope_core::dope_sys::io::reactor::event::Report;
use dope_core::io::event::{Dispatch, Selected};
use std::{cell::Cell, marker::PhantomData, ops::ControlFlow, pin::Pin};

use dope_core::{
    driver::{
        self,
        life::{self, finish::Finish},
        route::{
            KeyTag,
            indices::Edge,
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
use o3::buffer::storage::Shared;

use crate::common::Reported;

type Slots<'d, A> = oneshot::raw::Pool<'d, KeyTag<23>, A, socket::Inet, Shared>;

pub struct Fixture<'d, A: 'd> {
    pub pool: Slots<'d, A>,
    pub held: Reserved<'d, KeyTag<23>>,
}

impl<'d, A: 'd> Fixture<'d, A> {
    pub fn try_new<const COUNT: usize>(
        driver: &mut driver::Local<'d>,
        files: table::Capacity,
    ) -> Result<Self, Resource> {
        let held = Reserved::try_new(driver, files).map_err(Resource::Descriptor)?;
        let base = Edge::from(conn::Capacity::fixed::<1>());
        let pool = Slots::prepare(base, conn::Capacity::fixed::<COUNT>().into(), driver)?;
        Ok(Self { pool, held })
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
        // SAFETY: this installed owner retains the original pool through finish.
        let mut io = unsafe { oneshot::raw::Io::new(this.pool, &mut *driver) };
        let progress = match event.select() {
            Selected::Socket(done) => io.socket(done.into_slot()),
            Selected::Connect(done) => match io.connect(done) {
                Ok(progress) => progress,
                Err(done) => return ControlFlow::Break(done.dispatch()),
            },
            other => return ControlFlow::Break(other.dispatch()),
        };
        if let oneshot::Progress::Complete { result, .. } = progress {
            assert!(
                !this.pool.has_io(),
                "terminal option rejection released its owner"
            );
            this.observed.set(Some(result));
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
