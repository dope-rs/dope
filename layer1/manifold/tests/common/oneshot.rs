use dope_core::dope_sys::io::reactor::event::Report;
use dope_core::io::event::{Dispatch, Selected};
use std::{cell::Cell, marker::PhantomData, ops::ControlFlow, pin::Pin};

use dope_core::{
    driver::{
        life::{self, finish::Finish},
        route::KeyTag,
        schedule::Turn,
        settings,
    },
    executor,
    io::socket,
};
use dope_manifold::network::conn::oneshot;
use o3::buffer::storage::Shared;

use crate::common::Reported;

pub struct Owner<'a, 'd> {
    pub pool: &'a mut oneshot::raw::Pool<'d, KeyTag<23>, u16, socket::Inet, Shared>,
    pub released: &'a mut usize,
}

impl<'d> executor::raw::Layout<'d> for Owner<'_, 'd> {
    type Scope = PhantomData<KeyTag<23>>;
    type ParkPlan = ();
}

// SAFETY: the original pool and its retained sources remain borrowed through
// native quiescence; only Finish consumes its remaining owners.
unsafe impl<'d> executor::raw::App<'d> for Owner<'_, 'd> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<KeyTag<23>>();

    fn finish(
        this: Pin<&mut Self>,
        _: life::Install<'_, 'd>,
        finish: &mut Finish<'_, 'd, impl Report<Event = Reported>>,
    ) {
        let this = this.get_mut();
        let mut cursor = 0;
        while this.pool.finish_next(&mut cursor, finish).is_some() {
            *this.released += 1;
        }
    }
}

pub struct Failure<'a, 'd> {
    pub pool: &'a mut oneshot::raw::Pool<'d, KeyTag<23>, (), socket::Inet, Shared>,
    pub observed: &'a Cell<Option<Result<(), oneshot::Error>>>,
}

impl<'d> executor::raw::Layout<'d> for Failure<'_, 'd> {
    type Scope = PhantomData<KeyTag<23>>;
    type ParkPlan = ();
}

// SAFETY: this exact pool retains its address and payload through terminal
// completion; native quiescence precedes finish consuming any remaining owner.
unsafe impl<'d> executor::raw::App<'d> for Failure<'_, 'd> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<KeyTag<23>>();

    fn dispatch<'event>(
        this: Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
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
