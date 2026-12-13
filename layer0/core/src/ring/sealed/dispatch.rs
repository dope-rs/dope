use std::{mem::MaybeUninit, ops::ControlFlow};

use dope_sys::{
    engine::{Drain, Port as _, Publish as _},
    io::reactor::event::fault,
    table::token::frame::{self, Decode as _},
};
use o3::mem::{Lease, quota, slot};

use crate::{
    driver::life::Shutdown,
    executor::{
        self,
        drive::{self, turn::modes::Handler},
    },
    io::event::{Dispatch, Kind},
    ring::sealed::{
        Loan,
        packet::{
            Packet,
            actions::{Action, Selection},
        },
    },
};

type Dispatched<H> = Result<(ControlFlow<H, Drain>, ControlFlow<()>), drive::Error>;

pub(crate) fn run<'d, 'p, Q, O, M, Tag>(
    mode: &mut M,
    quota: &Lease<quota::Return<'_, Tag, quota::Ledger<Tag>>>,
    work: M::Work,
    pending: &mut M::Pending<'p>,
    observer: &O,
) -> Dispatched<M::Held>
where
    'd: 'p,
    M: Handler<'d>,
    O: executor::Startup<Q>,
{
    let mut status = ControlFlow::Continue(());
    let result = {
        let mut budget;
        {
            let loan = Loan::new(mode.life());
            loan.backend
                .ring
                .acquire()
                .map_err(fault::Dispatch::pending)
                .map_err(drive::Error::Reactor)?;
            budget = quota.item().lease_up::<Kind<'d>>(usize::MAX);
            match *loan.pending {
                Some(Shutdown::Observed) => {
                    *loan.pending = None;
                    status = ControlFlow::Break(());
                }
                Some(Shutdown::Fresh) => {
                    if let Some(take) = budget.take() {
                        take.commit();
                        *loan.pending = None;
                        status = observer.observed(executor::Requested::<Q>::new());
                    }
                }
                None => {}
            }
        }
        'poll: loop {
            let Some(take) = budget.take() else {
                break ControlFlow::Continue(());
            };
            let life = mode.life();
            let mut input = MaybeUninit::uninit();
            let packet = match Packet::next(slot::Vacant::new(&mut input), life.local.backend)
                .map_err(fault::Dispatch::pending)
                .map_err(drive::Error::Reactor)
            {
                Ok(Some(packet)) => packet,
                Ok(None) => break ControlFlow::Continue(()),
                Err(error) => break ControlFlow::Break(Err(error)),
            };
            take.commit();
            let Some(packet) = packet else {
                continue;
            };
            let reclaim = packet.is_reclaim();
            let mut selected = Selection::default();
            let mut loan = Loan::new(life);
            let mut output = MaybeUninit::uninit();
            let output = slot::Vacant::new(&mut output);
            let event = 'route: {
                let settled = match selected.route(packet, &mut loan) {
                    Err(cause) => Err(cause),
                    Ok(action) if reclaim => loan.complete::<false>(action, &mut selected),
                    Ok(Action::Settled) => Ok(()),
                    Ok(Action::Flight(bound, route)) => {
                        let value = match bound.resolve(&mut selected, &loan.fds, output) {
                            Ok(value) => value,
                            Err(cause) => break 'route Err(cause),
                        };
                        break 'route Ok(Dispatch::new(value, route));
                    }
                    Ok(Action::Framework(mut packet, control)) => {
                        let packet = packet.get_mut();
                        match packet.parts.frame(control) {
                            frame::Control::Shutdown => {
                                if let Err(cause) = packet.parts.raw.outcome.shutdown() {
                                    break 'route Err(packet.parts.reject(
                                        fault::Subject::Control(control.control()),
                                        fault::Violation::Outcome(cause),
                                    ));
                                }
                                *loan.source = None;
                                status = observer.observed(executor::Requested::<Q>::new());
                                Ok(())
                            }
                            frame::Control::Tuning(tune) => {
                                let control = control.control();
                                match packet
                                    .parts
                                    .advance(&mut loan.backend.tuning, tune, control)
                                {
                                    Ok(Some(state)) => {
                                        break 'route packet.tuning(
                                            state,
                                            loan.flights,
                                            &loan.fds,
                                            control,
                                            output,
                                        );
                                    }
                                    Ok(None) => Ok(()),
                                    Err(cause) => Err(cause),
                                }
                            }
                            frame::Control::ClosePrep => {
                                packet.parts.close_prep(control, loan.report);
                                continue 'poll;
                            }
                            frame::Control::Unknown => Err(packet.parts.control(control)),
                        }
                    }
                };
                match settled {
                    Ok(()) => continue 'poll,
                    Err(cause) => Err(cause),
                }
            };
            let event = match event {
                Ok(event) => event,
                Err(cause) => {
                    selected.release(loan.backend, loan.fds.as_ref());
                    break ControlFlow::Break(Err(fault::Dispatch::pending(cause).into()));
                }
            };
            if let ControlFlow::Break(value) = mode.emit(event, work, pending) {
                break ControlFlow::Break(Ok(value));
            }
        }
    };
    let backend = &mut *mode.life().local.backend;
    let events = match result {
        ControlFlow::Continue(()) => {
            let complete = backend.ring.refresh();
            if let Some(out) = backend.ring.output() {
                out.flush();
            }
            let count = complete
                .map_err(fault::Dispatch::pending)
                .map_err(drive::Error::Reactor)?;
            let pending = count.get() != 0 || backend.tuning.has_pending();
            ControlFlow::Continue(if pending {
                Drain::Pending
            } else {
                Drain::Drained
            })
        }
        ControlFlow::Break(result) => {
            if let Some(out) = backend.ring.output() {
                out.publish();
                out.flush();
            }
            ControlFlow::Break(result?)
        }
    };
    Ok((events, status))
}
