use engine::core::dope_sys::io::reactor::event::Report;
use std::{convert::Infallible, marker::PhantomPinned, pin::Pin};

use engine::core::{
    driver::{life, route::KeyTag, schedule, settings},
    executor::{self, session::Permit},
};

use crate::common::macros::fairness::Record;

pub struct Eager<'d, const ID: u8, const COORD: bool = false> {
    record: Record<'d>,
    _pinned: PhantomPinned,
}

impl<'d, const ID: u8, const COORD: bool> Eager<'d, ID, COORD> {
    pub fn new(record: Record<'d>) -> Self {
        Self {
            record,
            _pinned: PhantomPinned,
        }
    }
}

impl<'d, const ID: u8, const COORD: bool> executor::Observer<'d> for Eager<'_, ID, COORD> {
    type Scope = Infallible;
    const CLAIM: settings::Routes = settings::Routes::singleton::<KeyTag<ID>>();
    const COORDS: usize = COORD as usize;
    const PARK: bool = true;

    fn parked<'i>(
        this: Pin<&Self>,
        turn: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
        _: Permit<'i, 'd>,
    ) where
        Self: 'i,
    {
        let record = this.record;
        if !record.active.get() {
            return;
        }
        if COORD {
            let mut work = turn.coord();
            while work.take().is_ok() {
                record.count.update(|n| n + 1);
            }
        } else {
            while turn.app().permit().is_some() {
                record.count.update(|n| n + 1);
            }
        }
    }
}
