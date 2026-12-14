use dope_core::{
    dope_sys::{
        io::reactor::{
            complete::flags::Flow,
            event::{Report, kind},
        },
        kernel,
    },
    io::event::{Control, Dispatch, Selected},
};
use std::{cell::Cell, marker::PhantomData, ops::ControlFlow, rc::Rc};

use dope_core::{
    Errno,
    driver::{route, schedule},
    executor,
};
use dope_manifold::client::close;
use dope_test::harness::{
    observe::Trace,
    signals::{Gate, Progress as _},
};

use crate::common::{
    Reported,
    manifold::client::{
        finish::close::members::DemandState,
        side::driver::{Driver, Scenario, Step},
    },
};

#[derive(Debug, PartialEq, Eq)]
pub enum Event {
    Input,
    Eof,
    Failed(Errno),
    Closed(close::Reason),
}

pub struct State {
    pub(crate) error: Errno,
    pub(crate) queued: Gate,
    pub(crate) cancelled_flow: Cell<Option<Flow>>,
    pub(crate) events: Trace<Event, 4>,
}

impl State {
    pub fn try_reset() -> Result<Rc<Self>, kernel::Invalid> {
        Ok(Rc::new(Self {
            error: Errno::try_from(libc::ECONNRESET)?,
            queued: Gate::new(),
            cancelled_flow: Cell::new(None),
            events: Trace::new(),
        }))
    }

    pub fn assert_reset(&self) {
        assert_eq!(self.queued.hits(), 1);
        assert_eq!(self.cancelled_flow.get(), Some(Flow::Last));
    }
}

pub struct Host<'d> {
    state: Option<Rc<State>>,
    renewal: Option<Rc<DemandState>>,
    /// Identifies the injected completion retained by the executor for replay.
    pending: Option<route::Erased<'d, kind::Recv>>,
}

impl Host<'_> {
    pub fn install<M>(
        inner: M,
        state: Option<Rc<State>>,
        renewal: Option<Rc<DemandState>>,
    ) -> Driver<M, Self> {
        Driver {
            inner,
            state: Self {
                state,
                renewal,
                pending: None,
            },
        }
    }
}

impl<'d, M> Scenario<'d, M> for Host<'d>
where
    M: executor::raw::App<'d, Scope = PhantomData<route::KeyTag<0>>, ParkPlan = ()>,
{
    fn dispatch<'e>(
        &mut self,
        mut step: Step<'_, '_, 'd, M, impl Report<Event = Reported>>,
        done: Dispatch<'e, 'd, M::Scope>,
    ) -> ControlFlow<Dispatch<'e, 'd, M::Scope>> {
        let turn = step.turn();
        let (done, queued) = match (done.select(), self.state.as_deref()) {
            (Selected::Connect(member), _) => {
                if let Some(demand) = self.renewal.take() {
                    let pending = demand.pending.replace(None);
                    let live = demand.live.replace(None);
                    demand.needed.set(false);
                    demand.withdrawn.set(false);
                    assert_ne!(turn.maint().remaining(), 0, "native admission maintenance");
                    {
                        let _share = turn.maint().share::<{ schedule::LIMIT }>();
                        step.park();
                    }
                    assert!(
                        demand.withdrawn.get(),
                        "withdrawal is reconciled before native admission"
                    );
                    demand.needed.set(true);
                    demand.pending.set(pending);
                    demand.live.set(live);
                }
                (member.dispatch(), None)
            }
            (Selected::RecvControl(member), Some(state))
                if state.queued.hits() == 0 && self.pending.is_none() =>
            {
                let (done, slot) = member.take();
                let token = done.token();
                let flow = done.flow();
                let (event, stopped) = done.terminal(state.error, slot);
                if stopped {
                    state.cancelled_flow.set(Some(flow));
                    self.pending = Some(token);
                }
                let Ok(done) = event.scoped() else {
                    unreachable!("route")
                };
                (done, stopped.then_some(&state.queued))
            }
            (Selected::RecvControl(member), Some(state)) => {
                let done = member.get();
                let replay = state.queued.hits() == 0
                    && done.flow() == Flow::Last
                    && matches!(done.data(), Control::Failed(error) if *error == state.error)
                    && self
                        .pending
                        .is_some_and(|pending| route::Token::from(pending) == done.token().into());
                (member.dispatch(), replay.then_some(&state.queued))
            }
            (other, _) => (other.dispatch(), None),
        };
        let result = step.dispatch(done);
        if let Some(queued) = queued
            && result.is_continue()
        {
            self.pending.take();
            queued.hit();
        }
        result
    }
}
