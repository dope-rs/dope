use std::{mem::MaybeUninit, ops::ControlFlow};

use dope_sys::{
    engine::{Drain, Port as _, Publish as _},
    io::reactor::event::fault,
};
use o3::mem::{Lease, quota, slot};

use crate::{
    driver::life::Shutdown,
    executor::{
        self,
        drive::{self, turn::modes::Handler},
    },
    io::event::Kind,
    ring::sealed::packet::{
        Packet,
        actions::{Action, Notice},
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
            let life = mode.life();
            life.local
                .backend
                .ring
                .acquire()
                .map_err(fault::Dispatch::pending)
                .map_err(drive::Error::Reactor)?;
            budget = quota.item().lease_up::<Kind<'d>>(usize::MAX);
            match life.pending {
                Some(Shutdown::Observed) => {
                    life.pending = None;
                    status = ControlFlow::Break(());
                }
                Some(Shutdown::Fresh) => {
                    if let Some(take) = budget.take() {
                        take.commit();
                        life.pending = None;
                        status = observer.observed(executor::Requested::<Q>::new());
                    }
                }
                None => {}
            }
        }
        loop {
            let Some(take) = budget.take() else {
                break ControlFlow::Continue(());
            };
            let mut output = MaybeUninit::uninit();
            match Packet::poll::<false>(mode.life(), slot::Vacant::new(&mut output))
                .map_err(fault::Dispatch::pending)
                .map_err(drive::Error::Reactor)
            {
                Ok(Action::Control(Notice::Empty)) => break ControlFlow::Continue(()),
                Ok(Action::Control(notice)) => {
                    take.commit();
                    if let Notice::Shutdown = notice {
                        status = observer.observed(executor::Requested::<Q>::new());
                    }
                }
                Ok(Action::Emit(event)) => {
                    take.commit();
                    if let ControlFlow::Break(held) = mode.emit(event, work, pending) {
                        break ControlFlow::Break(Ok(held));
                    }
                }
                Err(error) => break ControlFlow::Break(Err(error)),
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
