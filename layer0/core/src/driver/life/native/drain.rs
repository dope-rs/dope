use dope_sys::{io::reactor::event, table::Slots as _};
use std::task::Poll;

use dope_sys::{
    Budget as _,
    table::{self, reclaim::Queue as _},
};
use state::lanes;

use crate::{
    Reported, driver,
    driver::{life::Lifecycle, route::queues, schedule::state},
    io::fd::domain::retire,
};

pub(crate) enum Lane {}

enum Record<'d> {
    Descriptor(retire::Pending<'d>),
    Route(queues::Retired<'d>),
}

#[derive(Clone, Copy)]
enum Cursor {
    Route,
    Descriptor,
}

pub(in crate::driver) struct Drain<'a, 'd, Report> {
    context: &'a mut Lifecycle<'d, Report>,
    cursor: Cursor,
}

impl<'a, 'd, Report: event::Report<Event = Reported>> Drain<'a, 'd, Report> {
    pub(in crate::driver) fn reclaim(
        ctx: &'a mut Lifecycle<'d, Report>,
        budget: &mut lanes::Budget<'_, 'd, Lane>,
    ) {
        let mut drain = Self {
            context: ctx,
            cursor: Cursor::Route,
        };
        loop {
            let Some(take) = budget.take() else { break };
            let Some(record) = drain.select() else { break };
            take.commit();
            if drain.record(record).is_pending() {
                break;
            }
        }
    }

    fn select(&mut self) -> Option<Record<'d>> {
        let driver = self.context.driver_ref();
        let files = driver.descriptors().retirement();
        if matches!(self.cursor, Cursor::Descriptor)
            && let Some(pending) = files.pending()
        {
            return Some(Record::Descriptor(pending));
        }
        match queues::Pending::pop(driver) {
            Some(id) => Some(Record::Route(id)),
            None => match self.cursor {
                Cursor::Route => files.pending().map(Record::Descriptor),
                Cursor::Descriptor => None,
            },
        }
    }

    fn record(&mut self, record: Record<'d>) -> Poll<()> {
        self.cursor = match self.cursor {
            Cursor::Route => Cursor::Descriptor,
            Cursor::Descriptor => Cursor::Route,
        };
        let ctx = &mut *self.context;
        match record {
            Record::Descriptor(pending) => {
                let view = ctx.local.driver.descriptors().retirement();
                table::Retire::submit(&mut *ctx.local.backend, pending, view, &mut *ctx.report)
            }
            Record::Route(id) => {
                ctx.context().storage().release(id);
                Poll::Ready(())
            }
        }
    }
}

pub(in crate::driver) fn routes(context: &mut driver::Local<'_>) {
    let driver = context.driver_ref();
    while let Some(id) = queues::Pending::pop(driver) {
        context.storage().release(id);
    }
}
