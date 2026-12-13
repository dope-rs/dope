use engine::core::io::event::Dispatch;
use std::{cell::Cell, marker::PhantomData, ops, pin::Pin};

use crate::common::macros::Field;
use engine::core::{
    driver::route::{self, KeyTag, kind},
    executor::{self, Monitor, Phase},
};

#[derive(Default)]
pub struct Counts {
    pub activate: Cell<u32>,
    pub tick: Cell<u32>,
    install: Cell<u32>,
    shutdown: Cell<u32>,
    finish: Cell<u32>,
}

impl Counts {
    pub fn lifecycle(&self) -> [u32; 3] {
        [self.install.get(), self.shutdown.get(), self.finish.get()]
    }
}

impl Monitor for Counts {
    fn record(&self, phase: Phase) {
        match phase {
            Phase::Installed => &self.install,
            Phase::Parked => &self.tick,
            Phase::Stopping => &self.shutdown,
            Phase::Finished => &self.finish,
            Phase::Released => return,
        }
        .update(|n| n + 1);
    }
}

impl<'d, const ID: u8> executor::Observer<'d> for Field<&Counts, ID> {
    type Scope = PhantomData<KeyTag<ID>>;
    const WAKE: Option<route::Id> = Some(route::Id::fixed::<ID>());
    const PARK: bool = true;

    fn monitor(this: Pin<&Self>) -> Option<&impl Monitor> {
        Some(this.get_ref().0)
    }

    fn receive<'event>(
        _: Pin<&Self>,
        _: Dispatch<'event, 'd, Self::Scope>,
    ) -> ops::ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        ops::ControlFlow::Continue(())
    }

    fn wake(this: Pin<&Self>, _: route::Erased<'d, kind::Any>) -> ops::ControlFlow<()> {
        this.0.activate.update(|n| n + 1);
        ops::ControlFlow::Break(())
    }
}
