use dope_core::dope_sys::io::reactor::event::Report;
use std::{cell::Cell, net::SocketAddr, ops::ControlFlow};

use dope_core::driver::{
    route::{self, indices::SlotIndex, kind::Any},
    schedule::{self, clock},
};
use dope_manifold::{
    app::env::Bundle,
    client::conn::engine,
    network::wire::Identity,
    service::{self, discover, sync::Preserve},
    timing::Balanced,
};

use crate::common::manifold::client::side::driver::{Driver, Scenario, Step};
use crate::common::{
    Reported,
    contract::codec::{self, errors::Truncated},
    manifold::client::finish::close::{
        members::Net,
        observe::{Events, Session},
    },
};

type Engine<'d> = engine::Machine<
    'd,
    'd,
    engine::Bundle<
        route::KeyTag<0>,
        Session<'d, codec::Pending<1>, Truncated>,
        service::Pool<'d, route::KeyTag<0>, Net, Preserve, SocketAddr, 1, discover::Silent<2>>,
        Bundle<Net, Identity, Balanced>,
    >,
>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Injection {
    Waiting,
    Queued {
        slot: SlotIndex,
        control: bool,
        connection: bool,
    },
    Done,
}

pub struct Exhausted<'a, 'd> {
    injected: &'a Cell<Injection>,
    due: clock::Deadline<'d>,
    events: &'a Cell<Events<'d>>,
}

impl<'a, 'd> Exhausted<'a, 'd> {
    pub fn install(
        inner: Engine<'d>,
        due: clock::Deadline<'d>,
        injected: &'a Cell<Injection>,
        events: &'a Cell<Events<'d>>,
    ) -> Driver<Engine<'d>, Self> {
        Driver {
            inner,
            state: Self {
                injected,
                due,
                events,
            },
        }
    }
}

impl<'d> Scenario<'d, Engine<'d>> for Exhausted<'_, 'd> {
    fn park(&mut self, mut step: Step<'_, '_, 'd, Engine<'d>, impl Report<Event = Reported>>) {
        let turn = step.turn();
        match self.injected.get() {
            Injection::Waiting if self.due <= turn.clock().now() => {
                let observed = self.events.take();
                let retired = observed.closed[0].0;
                let live = observed.conn.iter().copied().find(|conn| *conn != retired);
                self.events.set(observed);
                let Some(live) = live else {
                    return;
                };
                step.wake(live);
                let slot = live.lane().slot();
                self.injected.set(Injection::Queued {
                    slot,
                    control: false,
                    connection: false,
                });
                let _share = turn.maint().share::<{ schedule::LIMIT }>();
                assert_eq!(turn.maint().remaining(), 1);
                assert!(turn.maint().permit().is_some(), "activation share");
                step.park();
            }
            Injection::Queued {
                control,
                connection: conn,
                ..
            } => {
                assert!(control && conn, "both ready targets were consumed");
                let before = turn.maint().remaining();
                {
                    let _share = turn.maint().share::<{ schedule::LIMIT }>();
                    assert_eq!(turn.maint().remaining(), 1);
                    step.park();
                    assert_eq!(turn.maint().remaining(), 0, "quiet dirty head consumed");
                }
                assert_eq!(turn.maint().remaining(), before - 1);
                assert!(
                    turn.maint().remaining() > 0,
                    "unused sibling share refunded"
                );
                self.injected.set(Injection::Done);
            }
            _ => step.park(),
        }
    }

    fn activate(
        &mut self,
        step: Step<'_, '_, 'd, Engine<'d>, impl Report<Event = Reported>, route::Erased<'d, Any>>,
    ) -> ControlFlow<()> {
        let turn = step.turn();
        if let Injection::Queued {
            slot,
            mut control,
            connection: mut conn,
        } = self.injected.get()
        {
            if step.slot() == slot {
                conn = true;
            } else {
                assert_eq!(step.slot(), SlotIndex::fixed::<2>());
                control = true;
            }
            let handled = {
                let _share = turn.maint().share::<{ schedule::LIMIT }>();
                assert_eq!(turn.maint().remaining(), 1);
                assert!(turn.maint().permit().is_some(), "activation share");
                step.activate().0
            };
            self.injected.set(Injection::Queued {
                slot,
                control,
                connection: conn,
            });
            handled
        } else {
            step.activate().0
        }
    }
}
