use engine::core::dope_sys::io::reactor::event::Report;
use std::{cell::Cell, convert::Infallible, pin::Pin};

use crate::common::macros::Field;
use engine::core::{
    driver::{life, route::KeyTag, schedule, settings},
    executor::{self, session::Permit},
};

type Budget = Cell<Option<(usize, usize)>>;

impl<'d, const ID: u8> executor::Observer<'d> for Field<&Budget, ID> {
    type Scope = Infallible;
    const CLAIM: settings::Routes = settings::Routes::singleton::<KeyTag<ID>>();
    const PARK: bool = true;

    fn parked<'i>(
        this: Pin<&Self>,
        turn: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
        _: Permit<'i, 'd>,
    ) where
        Self: 'i,
    {
        if this.0.get().is_some() {
            return;
        }
        let mut maint = 0;
        while turn.maint().permit().is_some() {
            maint += 1;
        }
        let mut app = 0;
        while turn.app().permit().is_some() {
            app += 1;
        }
        this.0.set(Some((maint, app)));
    }
}
