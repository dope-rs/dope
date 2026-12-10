use crate::{
    app::receive::{Batch, Mode, Outcome, Owned, Scoped},
    network::{
        conn::{
            event::{self, ParkError},
            pool::recv::{delivery, input, storage},
            setup::Native as _,
            slot::types,
        },
        listener::{
            self, handler,
            runtime::policies::Budget,
            writer::{self, phase},
        },
        wire::{
            self,
            receive::{self, Policy, discard, mode, reserve},
            terminal,
        },
    },
};
use dope_core::{
    dope_sys::io::reactor::event::Report,
    driver::{life, route::Identity, schedule},
};
use o3::mem::{self, lease, slot};
use reserve::{Kind as _, Park as _};
use std::{mem::MaybeUninit, ops::ControlFlow};

mod scope;

pub(in crate::network::listener) trait Input<W: wire::Spec>:
    Mode<W>
{
    type Work<'turn, 'd: 'turn>: Budget<'turn, 'd, W>
    where
        W: 'd;

    fn read<'a, 'bytes, 'turn, 'watch, 'w: 'a, 'd: 'w + 'bytes + 'turn, ID: Identity + 'd, A>(
        selected: listener::Selected<'a, 'w, 'd, ID, A>,
        bytes: slot::Occupied<'bytes, crate::Received<'d>>,
        arm: bool,
        work: &mut Self::Work<'turn, 'd>,
        call: &mut listener::Dispatch<'_, 'watch, 'w, 'd, ID, A>,
        egress: &mut listener::Egress<'w, 'd, ID, A>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        W: 'w + 'd,
        A: handler::Application<'w, 'd, ID, Wire = W, Input = Self>;

    fn replay<'a, 'watch, 'w: 'a, 'd: 'w, ID: Identity + 'd, A>(
        _: listener::Selected<'a, 'w, 'd, ID, A>,
        _call: &mut listener::Dispatch<'_, 'watch, 'w, 'd, ID, A>,
        _egress: &mut listener::Egress<'w, 'd, ID, A>,
        _driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> ControlFlow<()>
    where
        W: 'w + 'd,
        A: handler::Application<'w, 'd, ID, Wire = W, Input = Self>,
    {
        ControlFlow::Break(())
    }
}

impl<W: wire::Spec, const G: bool> Input<W> for Scoped<G> {
    type Work<'turn, 'd: 'turn>
        = ()
    where
        W: 'd;

    fn read<'a, 'bytes, 'turn, 'watch, 'w: 'a, 'd: 'w + 'bytes + 'turn, ID: Identity + 'd, A>(
        (mut resident, mut recv): listener::Selected<'a, 'w, 'd, ID, A>,
        bytes: slot::Occupied<'bytes, crate::Received<'d>>,
        arm: bool,
        _work: &mut Self::Work<'turn, 'd>,
        call: &mut listener::Dispatch<'_, 'watch, 'w, 'd, ID, A>,
        egress: &mut listener::Egress<'w, 'd, ID, A>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        W: 'w + 'd,
        A: handler::Application<'w, 'd, ID, Wire = W, Input = Self>,
    {
        let mut output = MaybeUninit::uninit();
        let mut chunk = match delivery::read_native::<ID, W, Self, mode::Disabled, ()>(
            &mut resident.get_mut().control,
            &mut recv,
            bytes,
            (),
            arm,
            call.runtime,
            slot::raw::Vacant::new(&mut output),
        ) {
            Ok((chunk, ())) => chunk,
            Err(cause) => {
                let _ = writer::received::<ID, A>(resident, recv, Err(cause), call, egress, driver);
                return;
            }
        };
        let key = recv.rearm.key();
        let (output, queue) = egress.lanes.bind_mut(key);
        let (step, ended) = 'done: {
            let (conn, stored) = storage::raw::split(&mut resident);
            let types::Entry {
                control: source,
                state,
            } = &mut **conn;
            let mut scope = call.writer.scope(source, output, key, queue);
            let result = match scope::receive(
                chunk.get_mut(),
                call.authority,
                call.app.as_mut(),
                &mut state.conn,
                &mut scope,
                driver.context(),
            ) {
                Ok(done) => {
                    drop(chunk);
                    Ok(done)
                }
                Err(_) => {
                    if let Some(vacant) = stored.vacant() {
                        vacant.insert(chunk.into_inner());
                        break 'done (
                            ControlFlow::Continue(phase::pending(
                                call.app.as_mut(),
                                &mut state.conn,
                                scope,
                                &mut recv,
                                &egress.flights,
                                driver.context(),
                            )),
                            false,
                        );
                    }
                    drop(chunk);
                    Err(event::Disposition::Parked(event::ParkRecv::Failed(
                        ParkError::Occupied,
                    )))
                }
            };
            phase::received(
                result,
                call.app.as_mut(),
                &mut state.conn,
                scope,
                &egress.flights,
                driver.context(),
            )
        };
        let _ = listener::raw::settle::<false, ID, A>(
            resident,
            recv,
            (step, ended),
            call,
            output,
            queue,
            driver,
        );
    }

    fn replay<'a, 'watch, 'w: 'a, 'd: 'w, ID: Identity + 'd, A>(
        (mut resident, mut recv): listener::Selected<'a, 'w, 'd, ID, A>,
        call: &mut listener::Dispatch<'_, 'watch, 'w, 'd, ID, A>,
        egress: &mut listener::Egress<'w, 'd, ID, A>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> ControlFlow<()>
    where
        W: 'w + 'd,
        A: handler::Application<'w, 'd, ID, Wire = W, Input = Self>,
    {
        let key = recv.rearm.key();
        let (output, queue) = egress.lanes.bind_mut(key);
        let (conn, stored) = storage::raw::split(&mut resident);
        let Some(mut chunk) = stored.occupied() else {
            return ControlFlow::Break(());
        };
        let types::Entry {
            control: source,
            state,
        } = &mut **conn;
        let mut scope = call.writer.scope(source, output, key, queue);
        match scope::receive(
            chunk.get_mut(),
            call.authority,
            call.app.as_mut(),
            &mut state.conn,
            &mut scope,
            driver.context(),
        ) {
            Ok(done) => {
                chunk.clear();
                let (step, ended) = phase::received(
                    Ok(done),
                    call.app.as_mut(),
                    &mut state.conn,
                    scope,
                    &egress.flights,
                    driver.context(),
                );
                listener::raw::settle::<true, ID, A>(
                    resident,
                    recv,
                    (step, ended),
                    call,
                    output,
                    queue,
                    driver,
                )
            }
            Err(_) => {
                let unheld = phase::pending(
                    call.app.as_mut(),
                    &mut state.conn,
                    scope,
                    &mut recv,
                    &egress.flights,
                    driver.context(),
                );
                listener::raw::settle::<false, ID, A>(
                    resident,
                    recv,
                    (ControlFlow::Continue(unheld), false),
                    call,
                    output,
                    queue,
                    driver,
                )
            }
        }
    }
}

impl<W: wire::Spec> Input<W> for Owned
where
    <W::Receive as receive::Policy<W>>::Credit: delivery::Ownership<
            W,
            <<<W as wire::Spec>::Receive as Policy<W>>::Reserve as reserve::Kind<W>>::Store<
                <Self as input::Mode<W>>::Storage,
            >,
        >,
{
    type Work<'turn, 'd: 'turn>
        = ()
    where
        W: 'd;

    fn read<'a, 'bytes, 'turn, 'watch, 'w: 'a, 'd: 'w + 'bytes + 'turn, ID: Identity + 'd, A>(
        (mut resident, mut recv): listener::Selected<'a, 'w, 'd, ID, A>,
        bytes: slot::Occupied<'bytes, crate::Received<'d>>,
        arm: bool,
        _work: &mut Self::Work<'turn, 'd>,
        call: &mut listener::Dispatch<'_, 'watch, 'w, 'd, ID, A>,
        egress: &mut listener::Egress<'w, 'd, ID, A>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        W: 'w + 'd,
        A: handler::Application<'w, 'd, ID, Wire = W, Input = Self>,
    {
        let mut output = MaybeUninit::uninit();
        let input = match delivery::read_native::<
            ID,
            W,
            Self,
            <W::Receive as receive::Policy<W>>::Credit,
            (),
        >(
            &mut resident.get_mut().control,
            &mut recv,
            bytes,
            (),
            arm,
            call.runtime,
            slot::raw::Vacant::new(&mut output),
        ) {
            Ok((input, ())) => input,
            Err(cause) => {
                let _ = writer::received::<ID, A>(resident, recv, Err(cause), call, egress, driver);
                return;
            }
        };
        let key = recv.rearm.key();
        let (output, queue) = egress.lanes.bind_mut(key);
        let (step, ended) = {
            let conn = resident.get_mut();
            let types::Entry {
                control: source,
                state,
            } = &mut **conn;
            let mut scope = call.writer.scope(source, output, key, queue);
            let core = driver.context();
            scope.progress(core);

            let done = A::receive::<
                <<<A::Wire as wire::Spec>::Receive as receive::Policy<A::Wire>>::Batch<'_>
                    as Iterator>::Item,
            >(
                call.app.as_mut(),
                &mut state.conn,
                scope.reborrow(),
                input.into_inner(),
                core,
            );
            phase::received(
                Ok(done),
                call.app.as_mut(),
                &mut state.conn,
                scope,
                &egress.flights,
                core,
            )
        };
        let _ = listener::raw::settle::<false, ID, A>(
            resident,
            recv,
            (step, ended),
            call,
            output,
            queue,
            driver,
        );
    }
}

impl<W, I> Input<W> for I
where
    W: wire::Spec,
    I: Batch + Mode<W> + input::Mode<W, Kind = input::Borrowed>,
{
    type Work<'turn, 'd: 'turn>
        = mem::raw::Shared<'turn, schedule::Domain<'d>, lease::Open>
    where
        W: 'd;

    fn read<'a, 'bytes, 'turn, 'watch, 'w: 'a, 'd: 'w + 'bytes + 'turn, ID: Identity + 'd, A>(
        (mut resident, mut recv): listener::Selected<'a, 'w, 'd, ID, A>,
        mut bytes: slot::Occupied<'bytes, crate::Received<'d>>,
        mut arm: bool,
        work: &mut Self::Work<'turn, 'd>,
        call: &mut listener::Dispatch<'_, 'watch, 'w, 'd, ID, A>,
        egress: &mut listener::Egress<'w, 'd, ID, A>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        W: 'w + 'd,
        A: handler::Application<'w, 'd, ID, Wire = W, Input = Self>,
    {
        let cause = 'receive: {
            let types::Control {
                engine,
                terminal,
                wire,
                send,
                ..
            } = &mut resident.get_mut().control;
            let (ready, wake) = engine.establish.ready();
            let terminal::Admission::Open(end) =
                terminal.both(engine.is_discarded(), &mut engine.recv, ready, &mut arm)
            else {
                let cause = event::ControlRecv::Discarded { finished: false };
                break 'receive recv.reject(bytes, (), arm, cause);
            };
            let send = engine.active.get().is_none().then_some(send);
            let loan = match <W::Receive as Policy<W>>::Reserve::reserve::<ID, I::Storage>(
                wire,
                send,
                call.runtime,
            ) {
                reserve::Outcome::Ready(loan) => loan,
                reserve::Outcome::Blocked(block) => {
                    let parked =
                        block.park(&mut recv.storage, &mut recv.rearm, end, wake, (bytes, ()));
                    break 'receive event::Disposition::Parked(parked);
                }
                reserve::Outcome::Failed(cause) => {
                    end.terminal(terminal::Terminal::Failed(cause.into()));
                    break 'receive recv.reject(bytes, (), arm, event::ControlRecv::NoChunk);
                }
            };
            let native = bytes.get_mut();
            if let Some(finished) =
                <<W::Receive as receive::Policy<W>>::Discard as discard::Policy>::consume(
                    &mut engine.discard,
                    native,
                )
            {
                drop(loan);
                recv.rearm.queue_if(arm);
                break 'receive event::Disposition::Control(event::ControlRecv::Discarded {
                    finished,
                });
            }
            let mut input =
                <W::Receive as receive::Policy<W>>::process::<ID>(loan, native.as_mut(), end);
            let count = ExactSizeIterator::len(&input);
            if count == 0 {
                drop(input);
                recv.rearm.queue_if(arm);
                break 'receive event::Disposition::Control(event::ControlRecv::NoChunk);
            }
            let max =
                <<W::Receive as receive::Policy<W>>::Batch<'d> as receive::raw::Batch>::MAX_ITEMS;
            // SAFETY: this fresh reservation covers this policy's maximum. Its private
            // remainder has no child loans. The batch guarantees its exact count fits.
            unsafe { work.settle(max.get() - count) };
            recv.rearm.queue_if(arm);
            let key = recv.rearm.key();
            let (output, queue) = egress.lanes.bind_mut(key);
            let (step, ended) = {
                let conn = resident.get_mut();
                let types::Entry {
                    control: source,
                    state,
                } = &mut **conn;
                let mut scope = call.writer.scope(source, output, key, queue);
                scope.progress(driver.context());

                let done = 'items: {
                    for chunk in &mut input {
                        match A::receive(
                            call.app.as_mut(),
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
                    call.app.as_mut(),
                    &mut state.conn,
                    scope,
                    &egress.flights,
                    driver.context(),
                )
            };
            let _ = listener::raw::settle::<false, ID, A>(
                resident,
                recv,
                (step, ended),
                call,
                output,
                queue,
                driver,
            );
            drop(bytes);
            return;
        };
        let _ = writer::received::<ID, A>(resident, recv, Err(cause), call, egress, driver);
    }
}
