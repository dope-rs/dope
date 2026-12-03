use dope_core::io::event::Dispatch;
use std::{marker::PhantomData, pin::Pin};

use dope_core::{
    driver::{life, route::KeyTag, settings},
    executor::raw,
    io::{self, socket},
};
use dope_manifold::network::connection::oneshot;
use o3::buffer::storage::Shared;

pub struct Owner<'a, 'd> {
    pub pool: &'a mut oneshot::Pool<'d, KeyTag<23>, u16, socket::Inet, Shared>,
    pub released: &'a mut usize,
}

impl<'d> raw::Layout<'d> for Owner<'_, 'd> {
    type Scope = PhantomData<KeyTag<23>>;
    type ParkPlan = ();
}

// SAFETY: the original pool and its retained sources remain borrowed through
// native quiescence; only Finish consumes its remaining owners.
unsafe impl<'d> raw::App<'d> for Owner<'_, 'd> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<KeyTag<23>>();

    fn finish(
        this: Pin<&mut Self>,
        _: life::Install<'_, 'd>,
        finish: &mut life::finish::Finish<'_, 'd, impl io::Report>,
    ) {
        let this = this.get_mut();
        let mut cursor = 0;
        while this.pool.finish_next(&mut cursor, finish).is_some() {
            *this.released += 1;
        }
    }
}

pub struct OptionFailure<'a, 'd> {
    pub pool: &'a mut oneshot::Pool<'d, KeyTag<23>, (), socket::Inet, Shared>,
    pub observed: &'a std::cell::Cell<Option<Result<(), oneshot::Error>>>,
}

impl<'d> raw::Layout<'d> for OptionFailure<'_, 'd> {
    type Scope = PhantomData<KeyTag<23>>;
    type ParkPlan = ();
}

// SAFETY: this exact pool retains its address and payload through terminal
// completion; native quiescence precedes finish consuming any remaining owner.
unsafe impl<'d> raw::App<'d> for OptionFailure<'_, 'd> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<KeyTag<23>>();

    fn dispatch<'event>(
        this: Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: dope_core::driver::schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> std::ops::ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        use dope_core::io::event::Selected;

        let this = this.get_mut();
        // SAFETY: this installed owner retains the original pool through finish.
        let mut io = unsafe { oneshot::raw::Io::new(this.pool, &mut *driver) };
        let progress = match event.select() {
            Selected::Socket(done) => io.socket(done.into_slot()),
            Selected::Connect(done) => match io.connect(done) {
                Ok(progress) => progress,
                Err(done) => return std::ops::ControlFlow::Break(done.dispatch()),
            },
            other => return std::ops::ControlFlow::Break(other.dispatch()),
        };
        if let oneshot::Progress::Complete { result, .. } = progress {
            assert!(!this.pool.has_io(), "terminal option rejection released its owner");
            this.observed.set(Some(result));
        }
        std::ops::ControlFlow::Continue(())
    }

    fn finish(
        this: Pin<&mut Self>,
        _: life::Install<'_, 'd>,
        finish: &mut life::finish::Finish<'_, 'd, impl io::Report>,
    ) {
        let this = this.get_mut();
        let mut cursor = 0;
        while this.pool.finish_next(&mut cursor, finish).is_some() {}
    }
}
