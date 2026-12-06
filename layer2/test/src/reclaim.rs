use dope_core::dope_sys::io::reactor::event::{Reclaimed, Report};
use dope_core::{
    dope_sys::table::closed::File,
    driver::{
        route::{self, indices::SlotIndex, kind::Any},
        settings,
    },
    io::fd::handles,
};

pub trait Matches<E> {
    fn matches(&self, event: &E) -> bool;
}

#[derive(Debug)]
pub enum Error {
    AcceptedIndex {
        event: crate::Reported,
        capacity: usize,
    },
    AcceptedOwner(crate::Reported),
    ClosedIndex {
        event: crate::Reported,
        capacity: usize,
    },
    ClosedOwner(crate::Reported),
    Close(crate::Reported),
}

#[derive(Debug)]
pub struct Reports<const ROUTES: usize> {
    accepted: usize,
    capacity: usize,
    routes: [route::Route; ROUTES],
    closed: Vec<handles::PhysicalSlot>,
    events: Vec<crate::Reported>,
    failure: Option<Error>,
}

impl<const ROUTES: usize> Reports<ROUTES> {
    pub fn new<R: Into<route::Route>>(config: settings::Config, routes: [R; ROUTES]) -> Self {
        let files = config.file_slots();
        Self {
            accepted: files.accept().count().get(),
            capacity: files.capacity().count().get(),
            routes: routes.map(Into::into),
            closed: Vec::new(),
            events: Vec::new(),
            failure: None,
        }
    }

    pub fn closed(&self) -> Result<&[handles::PhysicalSlot], &Error> {
        self.try_observed()?;
        Ok(&self.closed)
    }
    pub fn events(&self) -> Result<&[crate::Reported], &Error> {
        self.try_observed()?;
        Ok(&self.events)
    }
    #[track_caller]
    pub fn assert_empty(&self) {
        assert!(matches!(self.events(), Ok([])), "{self:?}");
    }
    pub fn into_events(self) -> Result<Vec<crate::Reported>, Error> {
        self.failure.map_or(Ok(self.events), Err)
    }
    pub fn matches_one(&self, expected: &impl Matches<crate::Reported>) -> Result<bool, &Error> {
        Ok(matches!(self.events()?, [event] if expected.matches(event)))
    }

    fn try_observed(&self) -> Result<(), &Error> {
        self.failure.as_ref().map_or(Ok(()), Err)
    }
}

#[derive(Default)]
pub struct Events(pub Vec<crate::Reported>);

impl Events {
    #[track_caller]
    pub fn assert_empty(&self) {
        assert!(
            self.0.is_empty(),
            "unexpected reclaimed operations: {:?}",
            self.0
        );
    }

    #[track_caller]
    pub fn assert_only_shutdowns(&self) {
        assert!(
            self.0
                .iter()
                .all(|event| matches!(event, Reclaimed::Shutdown)),
            "unexpected reclaimed operations: {:?}",
            self.0
        );
    }

    pub fn assert_stop(&self) {
        assert!(
            matches!(self.0.as_slice(), [] | [Reclaimed::Shutdown]),
            "unexpected reclaimed operations: {:?}",
            self.0
        );
    }
}

impl Report for Events {
    type Event = crate::Reported;

    fn report(&mut self, event: crate::Reported) {
        self.0.push(event);
    }
}

impl<const ROUTES: usize> Report for Reports<ROUTES> {
    type Event = crate::Reported;

    fn report(&mut self, event: crate::Reported) {
        let origin = <route::FrameworkTag<Any> as route::Tag>::ROUTE;
        if let Reclaimed::Accept {
            result: Ok(handles::Reclaimed::Queued(slot) | handles::Reclaimed::Quarantined(slot)),
            ..
        } = &event
        {
            if (SlotIndex::from(*slot).index().get() as usize) >= self.accepted {
                if self.failure.is_none() {
                    self.failure = Some(Error::AcceptedIndex {
                        event,
                        capacity: self.accepted,
                    });
                }
                return;
            }
            if slot.route() != origin {
                if self.failure.is_none() {
                    self.failure = Some(Error::AcceptedOwner(event));
                }
                return;
            }
        }
        match event {
            Reclaimed::Close {
                slot,
                file: File::Closed(Ok(())),
                reactor: Ok(()),
            } => {
                let index = SlotIndex::from(slot).index().get() as usize;
                if index >= self.capacity {
                    if self.failure.is_none() {
                        self.failure = Some(Error::ClosedIndex {
                            event,
                            capacity: self.capacity,
                        });
                    }
                    return;
                }
                let admitted = slot.route() == origin
                    || (index >= self.accepted && self.routes.contains(&slot.route()));
                if !admitted {
                    if self.failure.is_none() {
                        self.failure = Some(Error::ClosedOwner(event));
                    }
                    return;
                }
                self.closed.push(slot);
            }
            event @ Reclaimed::Close { .. } => {
                if self.failure.is_none() {
                    self.failure = Some(Error::Close(event));
                }
            }
            event => self.events.push(event),
        }
    }
}
