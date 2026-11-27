use dope_core::{
    driver::{
        result::poll::Close,
        route::{self, indices::SlotIndex, kind::Any},
        settings,
    },
    io::{Reclaimed, fd::handles},
};

pub trait Matches<E> {
    fn matches(&self, event: &E) -> bool;
}

#[derive(Debug)]
pub enum Error {
    AcceptedIndex { event: Reclaimed, capacity: usize },
    AcceptedOwner(Reclaimed),
    ClosedIndex { event: Reclaimed, capacity: usize },
    ClosedOwner(Reclaimed),
    Close(Reclaimed),
}

#[derive(Debug)]
pub struct Reports<const ROUTES: usize> {
    accepted: usize,
    capacity: usize,
    routes: [route::Route; ROUTES],
    closed: Vec<handles::PhysicalSlot>,
    events: Vec<Reclaimed>,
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
    pub fn events(&self) -> Result<&[Reclaimed], &Error> {
        self.try_observed()?;
        Ok(&self.events)
    }
    pub fn into_events(self) -> Result<Vec<Reclaimed>, Error> {
        self.failure.map_or(Ok(self.events), Err)
    }
    pub fn matches_one(&self, expected: &impl Matches<Reclaimed>) -> Result<bool, &Error> {
        Ok(matches!(self.events()?, [event] if expected.matches(event)))
    }

    fn try_observed(&self) -> Result<(), &Error> {
        self.failure.as_ref().map_or(Ok(()), Err)
    }
}

#[derive(Default)]
pub struct Events(pub Vec<Reclaimed>);

impl dope_core::io::Report for Events {
    fn report(&mut self, event: Reclaimed) {
        self.0.push(event);
    }
}

impl<const ROUTES: usize> dope_core::io::Report for Reports<ROUTES> {
    fn report(&mut self, event: Reclaimed) {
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
                file: Close::Closed(Ok(())),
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
                // Retirement reports may carry only the framework's physical identity.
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
