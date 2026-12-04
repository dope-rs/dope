use crate::{
    app::receive::{Batch, Mode, Outcome},
    network::{
        conn::{
            event,
            pool::{pending, recv::input},
            slot::types,
        },
        listener::{
            self, handler,
            runtime::{accept::Accept, policies::scope},
            writer::{self, memory, phase, timers},
        },
        wire::{
            self,
            receive::{self, Policy, discard, reserve},
            terminal,
        },
    },
};
use dope_core::{
    dope_sys::io::reactor::event::Report,
    driver::{life, retained::flight, route::Identity, schedule},
};
use o3::mem::slot;
use reserve::{Kind as _, Park as _};
use std::pin;

pub(super) fn read<'a, 'bytes, 'watch, 'w: 'a, 'd: 'w + 'bytes, ID: Identity + 'd, W, I, A>(
    mut resident: listener::Resident<'a, 'w, 'd, ID, A>,
    mut recv: listener::Receive<'a, 'w, 'd, ID, A>,
    mut bytes: slot::Occupied<'bytes, crate::Received<'d>>,
    mut arm: bool,
    mut app: pin::Pin<&mut A>,
    accept: pin::Pin<&mut Accept<'watch, 'd, ID>>,
    timers: &mut timers::Schedule<'d, ID>,
    writes: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
    flights: &flight::raw::Slots<'d, ID>,
    egress: &mut listener::Egress<'w, 'd, ID, A>,
    runtime: &mut W::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) -> usize
where
    W: wire::Spec + 'd,
    I: Batch + Mode<W> + input::Mode<W, Kind = input::Borrowed>,
    A: handler::Application<'w, 'd, ID, Wire = W, Input = I>,
{
    let cause = 'receive: {
        let control = &mut resident.get_mut().control;
        let ready = control.engine.establish.ready_handle();
        let admit = if control.engine.lifecycle.close.is_discarded() {
            terminal::Admission::Closed
        } else {
            control
                .terminal
                .both(&mut control.engine.recv, ready, &mut arm)
        };
        let end = match admit {
            terminal::Admission::Open(end) => end,
            terminal::Admission::Closed => {
                drop(bytes);
                if arm {
                    recv.rearm.queue();
                }
                break 'receive event::Disposition::Control(event::ControlRecv::Discarded {
                    finished: false,
                });
            }
        };
        let loan = 'ready: {
            let cause = 'failed: {
                let block = 'blocked: {
                    let send = if control.engine.active.get().is_some() {
                        None
                    } else {
                        Some(&mut control.send)
                    };
                    let reserved = <<W as wire::Spec>::Receive as Policy<W>>::Reserve::reserve::<
                        ID,
                        I::Storage,
                    >(&mut control.wire, send, runtime);
                    match reserved {
                        reserve::Outcome::Ready(loan) => break 'ready loan,
                        reserve::Outcome::Blocked(block) => break 'blocked block,
                        reserve::Outcome::Failed(cause) => break 'failed cause,
                    }
                };
                drop(end);
                let parked = block.park(
                    &mut recv.storage,
                    &mut recv.rearm,
                    &mut control.engine,
                    event::Data::new(bytes.into_inner(), ()),
                );
                break 'receive event::Disposition::Parked(parked);
            };
            end.terminal(terminal::Terminal::Failed(cause.into()));
            drop(bytes);
            if arm {
                recv.rearm.queue();
            }
            break 'receive event::Disposition::Control(event::ControlRecv::NoChunk);
        };
        let native = bytes.get_mut();
        let (rest, finished) =
            <<W::Receive as receive::Policy<W>>::Discard as discard::Policy>::consume(
                &mut control.engine.discard,
                native,
            );
        if rest.is_zero() {
            drop(loan);
            drop(end);
            if arm {
                recv.rearm.queue();
            }
            break 'receive event::Disposition::Control(event::ControlRecv::Discarded { finished });
        }
        let mut input =
            <W::Receive as receive::Policy<W>>::process::<ID>(loan, native.as_mut(), end);
        let count = ExactSizeIterator::len(&input);
        if count == 0 {
            drop(input);
            if arm {
                recv.rearm.queue();
            }
            break 'receive event::Disposition::Control(event::ControlRecv::NoChunk);
        }
        if arm {
            recv.rearm.queue();
        }
        let key = recv.rearm.key();
        let (output, queue) = egress.lanes.bind_mut(key);
        let (step, ended) = {
            let conn = resident.get_mut();
            let types::Entry {
                control: source,
                state,
            } = &mut **conn;
            let mut scope = scope::open::<ID, A>(
                source,
                output,
                timers,
                writes,
                flights,
                pending.bound(key),
                queue,
                turn.reborrow().app(),
                driver.context(),
            );

            let done = 'items: {
                for chunk in &mut input {
                    match A::receive(
                        app.as_mut(),
                        &mut state.conn,
                        scope.reborrow(),
                        chunk,
                        driver.context(),
                    ) {
                        Outcome::Continue => {}
                        done @ (Outcome::CloseAfter | Outcome::Failed(_)) => {
                            break 'items done;
                        }
                    }
                }
                Outcome::Continue
            };
            drop(input);
            phase::received(
                Ok(done),
                app.as_mut(),
                &mut state.conn,
                scope,
                &egress.flights,
                driver.context(),
            )
        };
        let _ = writer::finish::<false, ID, A>(
            resident, recv, step, ended, app, accept, timers, writes, flights, output, queue,
            runtime, pending, turn, driver,
        );
        drop(bytes);
        return count;
    };
    let _ = writer::received::<ID, A>(
        resident,
        recv,
        Err(cause),
        app,
        accept,
        timers,
        writes,
        flights,
        egress,
        runtime,
        pending,
        turn,
        driver,
    );
    1
}
