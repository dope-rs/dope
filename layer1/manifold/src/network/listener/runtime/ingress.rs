use crate::{
    app::env,
    network::{
        conn::{
            event,
            pool::{
                self,
                recv::{
                    controls, reserve,
                    storage::{queue::Ops as _, tail},
                },
            },
        },
        listener::{
            self, Listener, handler,
            runtime::{
                control::{admit_deadline, due},
                policies,
            },
            writer,
        },
    },
};
use dope_core::{
    dope_sys::io::reactor::event::{Entry, Item, Report, kind},
    driver::{
        life,
        retained::flight,
        route::{self, Identity},
        schedule,
    },
    io::event::{Dispatch, Member},
};
use o3::mem::slot;
use policies::{Budget, Input as _};
use std::{mem::MaybeUninit, ops::ControlFlow, pin};

pub(in crate::network::listener) fn data<
    'event,
    'watch,
    'w,
    'd: 'w,
    ID: Identity + 'd,
    A,
    E,
    K: route::Selection,
>(
    mut listener: pin::Pin<&mut Listener<'watch, 'w, 'd, ID, A, E>>,
    member: Member<
        'event,
        'd,
        Entry<flight::Complete<'d>, kind::Recv, Item<crate::Received<'d>>>,
        K,
    >,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) -> ControlFlow<Dispatch<'event, 'd, K>>
where
    A: handler::Application<'w, 'd, ID>,
    E: env::Spec<Wire = A::Wire>,
    A::Input: policies::Input<A::Wire>,
{
    let token = member.get().token();
    let (key, mut work) = if let Some(now) = due(listener.as_ref(), driver.context()) {
        let key = listener.as_ref().project_ref().owner.pool.keys.parse(token);
        let target = key.as_ref().ok().map(|key| key.target());
        if let ControlFlow::Break(wake) =
            admit_deadline(listener.as_mut(), target, now, turn.reborrow(), driver)
        {
            wake.wake();
            return ControlFlow::Break(member.dispatch());
        }
        let work = match Budget::<A::Wire>::reserve(turn.app(), false) {
            schedule::Capacity::Available(work) => work,
            schedule::Capacity::Exhausted => {
                return ControlFlow::Break(member.dispatch());
            }
        };
        (key, work)
    } else {
        let work = match Budget::<A::Wire>::reserve(turn.app(), false) {
            schedule::Capacity::Available(work) => work,
            schedule::Capacity::Exhausted => {
                return ControlFlow::Break(member.dispatch());
            }
        };
        (
            listener.as_ref().project_ref().owner.pool.keys.parse(token),
            work,
        )
    };
    let (token, flow, bytes) = member.consume();
    let this = listener.project();
    let (slab, egress, mut call) = listener::Dispatch::parts(this, turn);
    if let Ok(key) = key
        && let Ok((mut resident, recv)) = slab.try_entry(key.connection())
    {
        match reserve::observe(&mut resident.get_mut().control, token.erase_route(), flow) {
            Ok(arm) => deliver::<true, ID, A>(
                (resident, recv),
                bytes,
                arm,
                &mut work,
                &mut call,
                egress,
                driver,
            ),
            Err(cause) => {
                drop(bytes);
                let _ = writer::received::<ID, A>(
                    resident,
                    recv,
                    Err(cause),
                    &mut call,
                    egress,
                    driver,
                );
            }
        }
        return ControlFlow::Continue(());
    }
    drop(work);
    drop(bytes);
    ControlFlow::Continue(())
}

pub(in crate::network::listener) fn resume<'watch, 'w, 'd: 'w, ID: Identity + 'd, A, E>(
    mut listener: pin::Pin<&mut Listener<'watch, 'w, 'd, ID, A, E>>,
    target: route::Target<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    A: handler::Application<'w, 'd, ID>,
    E: env::Spec<Wire = A::Wire>,
    A::Input: policies::Input<A::Wire>,
{
    let Ok(ready) = listener.as_mut().project().owner.pool.resume_recv(target) else {
        return;
    };
    let key = pool::Key::from_target(target);
    let mut first = true;
    loop {
        if let Some(now) = due(listener.as_ref(), driver.context())
            && let ControlFlow::Break(wake) = admit_deadline(
                listener.as_mut(),
                Some(target),
                now,
                turn.reborrow(),
                driver,
            )
        {
            wake.wake();
            break;
        }
        let this = listener.as_mut().project();
        let (slab, egress, mut call) = listener::Dispatch::parts(this, turn);
        let Ok((mut resident, mut recv)) = slab.try_entry(key) else {
            break;
        };
        if tail::Store::is_pending(&mut resident) {
            if resident.get().control.io().is_app_held() {
                break;
            }
            if !first && turn.app().permit().is_none() {
                driver.driver_ref().ready().activate(ready);
                break;
            }
            if A::Input::replay((resident, recv), &mut call, egress, driver).is_break() {
                break;
            }
            first = false;
            continue;
        }
        let source = &resident.get().control;
        if !source.terminal.has_eof()
            && !(source.engine.recv.is_paused() && !source.terminal.is_read_done())
            && let Some(front) = recv.storage.prepare_pop()
        {
            let mut work = match Budget::<A::Wire>::reserve(turn.app(), !first) {
                schedule::Capacity::Available(work) => work,
                schedule::Capacity::Exhausted => {
                    driver.driver_ref().ready().activate(ready);
                    break;
                }
            };
            let item = front.pop();
            first = false;
            let source = &mut resident.get_mut().control;
            let next = match item {
                event::Completion::Data(data) => match reserve::replay(source) {
                    Ok(arm) => {
                        let (bytes, ()) = data.into_parts();
                        let mut backing = MaybeUninit::uninit();
                        let bytes = slot::raw::Vacant::new(&mut backing).insert(bytes);
                        deliver::<false, ID, A>(
                            (resident, recv),
                            bytes,
                            arm,
                            &mut work,
                            &mut call,
                            egress,
                            driver,
                        );
                        continue;
                    }
                    Err(cause) => {
                        drop(data);
                        Some(cause)
                    }
                },
                event::Completion::Eof(value) => {
                    controls::replay::<true, ID, A::Wire, A::Input, (), _>(
                        source,
                        &mut recv,
                        call.writer.pending,
                        value,
                        driver,
                    )
                }
                event::Completion::Cancelled(value) => {
                    controls::replay::<false, ID, A::Wire, A::Input, (), _>(
                        source,
                        &mut recv,
                        call.writer.pending,
                        value,
                        driver,
                    )
                }
                event::Completion::Exhausted(value) => {
                    controls::replay::<false, ID, A::Wire, A::Input, (), _>(
                        source,
                        &mut recv,
                        call.writer.pending,
                        value,
                        driver,
                    )
                }
                event::Completion::Starved(value) => {
                    controls::replay::<false, ID, A::Wire, A::Input, (), _>(
                        source,
                        &mut recv,
                        call.writer.pending,
                        value,
                        driver,
                    )
                }
                event::Completion::Failed(value) => {
                    controls::replay::<false, ID, A::Wire, A::Input, (), _>(
                        source,
                        &mut recv,
                        call.writer.pending,
                        value,
                        driver,
                    )
                }
            };
            if let Some(next) = next {
                let _ =
                    writer::received::<ID, A>(resident, recv, Err(next), &mut call, egress, driver);
            }
            continue;
        }
        if resident.get().control.terminal.is_pending() {
            if resident.get().control.terminal.has_send() {
                call.writer.pending.bound(key).wake();
            }
            if writer::received::<ID, A>(
                resident,
                recv,
                Err(event::Disposition::Control(event::ControlRecv::NoChunk)),
                &mut call,
                egress,
                driver,
            )
            .is_continue()
            {
                first = false;
                continue;
            }
        }
        break;
    }
    listener.flush(turn, driver);
}

pub(in crate::network::listener) fn done<
    'event,
    'watch,
    'w,
    'd: 'w,
    const EOF: bool,
    ID: Identity + 'd,
    A,
    E,
    T,
    K: route::Selection,
>(
    listener: pin::Pin<&mut Listener<'watch, 'w, 'd, ID, A, E>>,
    member: Member<'event, 'd, Entry<flight::Complete<'d>, kind::Recv, Item<T>>, K>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    T: controls::Control<'d, EOF>,
    A: handler::Application<'w, 'd, ID>,
    E: env::Spec<Wire = A::Wire>,
{
    let value = member.into_slot();
    let this = listener.project();
    let keys = *this.owner.pool.keys;
    let (slab, egress, mut call) = listener::Dispatch::parts(this, turn);
    let token = value.token();
    let flow = value.flow();
    if let Ok(key) = keys.parse(token)
        && let Ok((mut resident, mut recv)) = slab.try_entry(key.connection())
    {
        if let Some(next) = controls::control::<true, EOF, ID, A::Wire, A::Input, (), T>(
            &mut resident.get_mut().control,
            &mut recv,
            call.writer.pending,
            value,
            driver,
        ) {
            let _ = writer::received::<ID, A>(resident, recv, Err(next), &mut call, egress, driver);
        }
        return;
    }
    driver.received(token, flow, T::result(value.data()));
}

fn deliver<
    'a,
    'bytes,
    'turn,
    'watch,
    'w: 'a,
    'd: 'w + 'bytes + 'turn,
    const FRESH: bool,
    ID: Identity + 'd,
    A,
>(
    (resident, mut recv): listener::Selected<'a, 'w, 'd, ID, A>,
    bytes: slot::Occupied<'bytes, crate::Received<'d>>,
    arm: bool,
    work: &mut <A::Input as policies::Input<A::Wire>>::Work<'turn, 'd>,
    call: &mut listener::Dispatch<'_, 'watch, 'w, 'd, ID, A>,
    egress: &mut listener::Egress<'w, 'd, ID, A>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    A: handler::Application<'w, 'd, ID>,
    A::Input: policies::Input<A::Wire>,
{
    let source = &resident.get().control;
    let paused = source.engine.recv.is_paused();
    let cancel = source.engine.recv.has_cancel();
    let parked;
    if let ControlFlow::Break(place) = recv.storage.park::<false>(paused, FRESH) {
        parked = match place {
            Ok(vacant) => {
                vacant.append(event::Completion::Data(event::Data::new(
                    bytes.into_inner(),
                    (),
                )));
                if cancel {
                    recv.rearm.queue();
                }
                event::ParkRecv::Deferred
            }
            Err(cause) => {
                drop(bytes);
                event::ParkRecv::Failed(cause)
            }
        };
    } else {
        A::Input::read((resident, recv), bytes, arm, work, call, egress, driver);
        return;
    }
    let _ = writer::received::<ID, A>(
        resident,
        recv,
        Err(event::Disposition::Parked(parked)),
        call,
        egress,
        driver,
    );
}
