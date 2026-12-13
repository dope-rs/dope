use dope_core::{Errno, dope_sys::thread};
use dope_runtime::process::{
    control::{Outcome, Publish, Reports},
    failure::{bus, bus::Event, execute},
    watch::{self, Cohort, Endpoint, Failure, Group, Poll},
};
use dope_test::dst::{Lane, Worker, World};
use o3::{
    alloc,
    base::{cell::region, time::Positive},
    mem,
};
use std::{
    cell::{Cell, RefCell},
    convert::Infallible,
    num::NonZeroU32,
    ops::ControlFlow,
    time::{Duration, Instant},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Case {
    Before,
    Exit,
    Explicit,
    Cleanup,
    Signal,
    Drain,
    Held,
}

#[derive(Debug, Eq, PartialEq)]
pub enum Step {
    Pick(u64, [bool; 3], Option<usize>),
    Sent(Worker, Event),
    Stop(Worker),
    Ready,
    Drain,
    Join(Worker),
    Drop(Worker),
}

pub struct Trial {
    world: World,
    case: Case,
    ready: Cell<bool>,
    ticks: Cell<u64>,
    trace: RefCell<Vec<Step>>,
    inbox: [Cell<Option<Event>>; 2],
}

type Message = (Worker, Result<Event, bus::Read>);
type Active = ControlFlow<Result<(), Errno>, Message>;
type Output = Outcome<(), Failure<Case>>;
type Error = execute::Error<Infallible, Case, Infallible, Worker>;

impl Trial {
    pub fn new(seed: u64, origin: Instant, case: Case) -> Self {
        Self {
            world: World::new(seed, origin),
            case,
            ready: Cell::new(false),
            ticks: Cell::new(0),
            trace: RefCell::new(Vec::with_capacity(64)),
            inbox: [const { Cell::new(None) }; 2],
        }
    }

    pub fn run(&self) -> Result<(), Error> {
        let slots = [Worker::First, Worker::Second].map(|id| Slot::new(self, id));
        region::Seed::scope(&mut (), |seed, ()| {
            let live = mem::raw::Cohort::new(seed);
            let ports = [live.member(()), live.member(())];
            Group::run(Pair(slots, ports), live, self)
        })
    }

    fn choose(&self, ready: [bool; 3]) -> Option<usize> {
        let step = self.ticks.get();
        assert!(step < 32, "lifecycle turn bound");
        self.ticks.set(step + 1);
        let actor = self.world.choose(step, ready);
        self.trace.borrow_mut().push(Step::Pick(step, ready, actor));
        assert!(self.world.try_advance(Duration::from_nanos(1)).is_ok());
        actor
    }

    pub fn trace(self) -> Vec<Step> {
        self.trace.into_inner()
    }
}

impl watch::Notify for &Trial {
    type Error = Infallible;
    type Heartbeat = Self;

    fn ready(self) -> Result<Self, Infallible> {
        assert!(!self.ready.replace(true));
        self.trace.borrow_mut().push(Step::Ready);
        Ok(self)
    }
}

impl watch::Heartbeat<Infallible> for &Trial {
    fn period(&self) -> Positive {
        Positive::from_secs::<1>()
    }

    fn pulse(&self) -> Result<(), Infallible> {
        unreachable!("heartbeat")
    }

    fn draining(&self) -> Result<(), Infallible> {
        self.trace.borrow_mut().push(Step::Drain);
        Ok(())
    }
}

struct Sink<'a>(&'a Trial, Worker);

impl Publish for Sink<'_> {
    fn record(&self, event: Event) -> Result<(), bus::Fault> {
        self.0.trace.borrow_mut().push(Step::Sent(self.1, event));
        if (self.0.case, self.1, event) == (Case::Cleanup, Worker::Second, Event::Done) {
            return Err(bus::Fault {
                event,
                failure: bus::Write::Syscall(Errno::NO_BUFFER_SPACE),
                shutdown: Some(Errno::BAD_DESCRIPTOR),
            });
        }
        assert!(self.0.inbox[self.1 as usize].replace(Some(event)).is_none());
        Ok(())
    }
}

struct Guard<'a>(&'a Trial, Lane<'a>);

impl Drop for Guard<'_> {
    fn drop(&mut self) {
        self.0.trace.borrow_mut().push(Step::Drop(self.1.worker()));
    }
}

struct Slot<'a> {
    owner: Guard<'a>,
    tx: Option<Reports<Sink<'a>>>,
    script: &'a [Event],
    stopped: bool,
    closed: bool,
    handoff: Option<bus::Read>,
    output: Option<Output>,
    hold: u8,
}

impl<'a> Slot<'a> {
    fn new(trial: &'a Trial, id: Worker) -> Self {
        use Event::{Done, Drain, Failed, Installed, Ready};
        let script: &[_] = match (id, trial.case) {
            (Worker::First, Case::Before) => &[Failed],
            (Worker::First, Case::Exit) => &[Installed, Ready, Done],
            (Worker::First, Case::Explicit | Case::Cleanup) => &[Installed, Ready, Failed],
            _ => &[Installed, Ready, Drain, Done],
        };
        Self {
            owner: Guard(trial, trial.world.lane(id)),
            tx: Some(Reports::new(Sink(trial, id))),
            script,
            stopped: false,
            closed: false,
            handoff: None,
            output: None,
            hold: if (id, trial.case) == (Worker::Second, Case::Held) {
                3
            } else {
                0
            },
        }
    }

    fn inbox(&self) -> &Cell<Option<Event>> {
        &self.owner.0.inbox[self.owner.1.worker() as usize]
    }

    fn is_ready(&self) -> bool {
        if self.inbox().get().is_some() {
            return false;
        }
        match self.script.first() {
            None => false,
            Some(Event::Drain) => self.stopped,
            Some(Event::Failed) => self.owner.0.case == Case::Before || self.owner.0.ready.get(),
            Some(Event::Done) => self.hold == 0 && (self.stopped || self.owner.0.ready.get()),
            Some(Event::Installed | Event::Ready) => true,
        }
    }

    fn step(&mut self) {
        let Some((event, rest)) = self.script.split_first() else {
            unreachable!("step")
        };
        self.script = rest;
        if rest.is_empty() {
            let Some(tx) = self.tx.take() else {
                unreachable!("terminal")
            };
            let result = match (*event, self.owner.0.case) {
                (Event::Failed, Case::Before) => Err(Failure::Entry(Case::Before)),
                (Event::Failed, _) => {
                    tx.publish(Event::Failed);
                    Ok(())
                }
                _ => Ok(()),
            };
            self.output = Some(tx.finish(result));
        } else {
            let Some(tx) = &self.tx else {
                unreachable!("sender")
            };
            tx.publish(*event);
        }
    }
}

impl Endpoint for &mut Slot<'_> {
    fn request(&mut self) -> Result<(), Errno> {
        assert!(!self.stopped);
        self.stopped = true;
        let id = self.owner.1.worker();
        self.owner.0.trace.borrow_mut().push(Step::Stop(id));
        if (id, self.owner.0.case) == (Worker::First, Case::Cleanup) {
            return Err(Errno::BAD_DESCRIPTOR);
        }
        Ok(())
    }

    fn recv(&mut self) -> Result<Event, bus::Read> {
        loop {
            let mut ready = [false; 3];
            ready[0] = self.inbox().get().is_some() || self.output.is_some();
            ready[1 + self.owner.1.worker() as usize] = self.is_ready();
            match self.owner.0.choose(ready) {
                Some(0) => return self.inbox().take().ok_or(bus::Read::Closed),
                Some(_) => self.step(),
                None => unreachable!("handoff"),
            }
        }
    }

    fn close(self, failure: Option<bus::Read>) {
        assert!(self.stopped && !self.closed);
        self.closed = true;
        self.handoff = failure;
    }
}

struct Pair<'a, 'id>([Slot<'a>; 2], [mem::raw::Member<'id, ()>; 2]);

impl Pair<'_, '_> {
    fn poll(&mut self, signal: bool) -> Option<Active> {
        loop {
            let trial = self.0[0].owner.0;
            let item = self.0.iter().find(|slot| slot.inbox().get().is_some());
            let ready = [
                signal || item.is_some(),
                self.0[0].is_ready(),
                self.0[1].is_ready(),
            ];
            match trial.choose(ready) {
                Some(0) if signal => return Some(ControlFlow::Break(Ok(()))),
                Some(0) => {
                    let Some(slot) = item else {
                        unreachable!("selection")
                    };
                    return Some(ControlFlow::Continue((
                        slot.owner.1.worker(),
                        slot.inbox().take().ok_or(bus::Read::Closed),
                    )));
                }
                Some(index) => self.0[index - 1].step(),
                None => {
                    assert_eq!(trial.case, Case::Held);
                    assert!(self.0[0].output.is_some() && self.0[1].tx.is_some());
                    assert!(self.0.iter().all(|slot| slot.stopped && !slot.closed));
                    assert!(
                        !trial
                            .trace
                            .borrow()
                            .iter()
                            .any(|step| matches!(step, Step::Join(_) | Step::Drop(_)))
                    );
                    assert!(self.0[1].hold > 0);
                    self.0[1].hold -= 1;
                    return None;
                }
            }
        }
    }
}

impl Poll<Active> for &mut Pair<'_, '_> {
    fn workers(&self) -> NonZeroU32 {
        NonZeroU32::MIN.saturating_add(1)
    }

    fn poll(&mut self, _: i32) -> Result<Option<Active>, Errno> {
        let trial = self.0[0].owner.0;
        Ok(Pair::poll(
            self,
            trial.case == Case::Signal
                || (matches!(trial.case, Case::Drain | Case::Held) && trial.ready.get()),
        ))
    }
}

impl Poll<Message> for &mut Pair<'_, '_> {
    fn workers(&self) -> NonZeroU32 {
        NonZeroU32::MIN.saturating_add(1)
    }

    fn poll(&mut self, _: i32) -> Result<Option<Message>, Errno> {
        Ok(Pair::poll(self, false).map(|choice| match choice {
            ControlFlow::Continue(item) => item,
            ControlFlow::Break(_) => unreachable!("signal"),
        }))
    }
}

impl<'a, 'id> Cohort<'id> for Pair<'a, 'id> {
    type Main = ();
    type State = Slot<'a>;
    type Cpu = Worker;
    type Error = Case;
    type Clock = Lane<'a>;
    const GATED: bool = true;

    fn clock(&self) -> Lane<'a> {
        self.0[0].owner.1
    }

    fn capacity(&self) -> usize {
        self.0.len()
    }

    fn start(&mut self) -> Result<(), (Worker, thread::Error)> {
        Ok(())
    }

    fn active<'p>(
        &'p mut self,
        _: mem::raw::Members<'p, 'id>,
    ) -> Result<impl Poll<Active>, alloc::Error> {
        Ok(self)
    }

    fn draining<'p>(
        &'p mut self,
        _: mem::raw::Members<'p, 'id>,
    ) -> Result<impl Poll<Message>, alloc::Error> {
        assert!(self.0.iter().all(|slot| slot.stopped));
        Ok(self)
    }

    fn ports<'p>(
        &'p mut self,
    ) -> impl Iterator<
        Item = (
            &'p mut mem::raw::Member<'id, Self::Main>,
            &'p mut Self::State,
        ),
    >
    where
        'id: 'p,
    {
        self.1.iter_mut().zip(&mut self.0)
    }

    fn port<'p>(_: &'p (), slot: &'p mut Self::State) -> impl Endpoint {
        slot
    }

    fn join(self) -> impl Iterator<Item = (Worker, Option<bus::Read>, Output)> {
        for slot in &self.0 {
            assert!(slot.closed && slot.output.is_some());
            slot.owner
                .0
                .trace
                .borrow_mut()
                .push(Step::Join(slot.owner.1.worker()));
        }
        self.0.into_iter().map(|slot| {
            let Some(output) = slot.output else {
                unreachable!("joined")
            };
            (slot.owner.1.worker(), slot.handoff, output)
        })
    }
}
