use crate::network::{
    conn::{
        event,
        pool::{
            self,
            recv::{
                controls, reserve,
                storage::{queue::Ops as _, tail},
            },
        },
        slot::types::Access as _,
    },
    listener::{
        self, Input, Listener, Wire,
        runtime::{
            control::{admit_deadline, due},
            policies,
        },
        topology, writer,
    },
};
use dope_core::{
    dope_sys::io::reactor::event::{Report, kind},
    driver::{life, route, schedule},
    io::event::{Dispatch, Entry, Item, Member},
};
use o3::mem::slot;
use policies::{Budget, Input as _};
use std::{mem::MaybeUninit, ops::ControlFlow, pin};

pub(in crate::network::listener) fn data<
    'event,
    'watch,
    'w,
    'd: 'w,
    P: topology::Spec<'w, 'd>,
    K: route::Selection,
>(
    mut listener: pin::Pin<&mut Listener<'watch, 'w, 'd, P>>,
    member: Member<'event, 'd, Entry<'d, kind::Recv, Item<crate::Received<'d>>>, K>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) -> ControlFlow<Dispatch<'event, 'd, K>>
where
    Input<'w, 'd, P>: policies::Input<Wire<'w, 'd, P>>,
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
        let schedule::Capacity::Available(work) =
            Budget::<Wire<'w, 'd, P>>::reserve(turn.app(), false)
        else {
            return ControlFlow::Break(member.dispatch());
        };
        (key, work)
    } else {
        let schedule::Capacity::Available(work) =
            Budget::<Wire<'w, 'd, P>>::reserve(turn.app(), false)
        else {
            return ControlFlow::Break(member.dispatch());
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
        && let Ok((mut resident, mut recv)) = slab.try_entry(key.connection())
    {
        let source = &mut resident.get_mut().0;
        let cause = match reserve::observe(source, token.erase_route(), flow) {
            Ok(arm) => {
                let paused = source.fields().engine.recv.is_paused();
                let ControlFlow::Break(place) = recv.storage.park::<false>(paused, true) else {
                    Input::<'w, 'd, P>::read(
                        (resident, recv),
                        bytes,
                        arm,
                        &mut work,
                        &mut call,
                        egress,
                        driver,
                    );
                    return ControlFlow::Continue(());
                };
                let parked = match place {
                    Ok(vacant) => {
                        vacant.append(event::Completion::Data(event::Data::new(
                            bytes.into_inner(),
                            (),
                        )));
                        recv.rearm
                            .queue_if(source.fields().engine.recv.has_cancel());
                        event::ParkRecv::Deferred
                    }
                    Err(cause) => {
                        drop(bytes);
                        event::ParkRecv::Failed(cause)
                    }
                };
                event::Disposition::Parked(parked)
            }
            Err(cause) => {
                drop(bytes);
                cause
            }
        };
        let _ = writer::received::<P::Id, P::App>(
            resident,
            recv,
            Err(cause),
            &mut call,
            egress,
            driver,
        );
    } else {
        drop(work);
        drop(bytes);
    }
    ControlFlow::Continue(())
}

pub(in crate::network::listener) fn resume<'watch, 'w, 'd: 'w, P: topology::Spec<'w, 'd>>(
    mut listener: pin::Pin<&mut Listener<'watch, 'w, 'd, P>>,
    target: route::Target<'d, P::Id>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    Input<'w, 'd, P>: policies::Input<Wire<'w, 'd, P>>,
{
    let Ok(ready) = listener.as_mut().project().owner.pool.resume_recv(target) else {
        return;
    };
    let key = pool::Parsed::from_target(target);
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
            if resident.get().0.fields().engine.is_app_held() {
                break;
            }
            if !first && turn.app().permit().is_none() {
                ready.wake();
                break;
            }
            if Input::<'w, 'd, P>::replay((resident, recv), &mut call, egress, driver).is_break() {
                break;
            }
            first = false;
            continue;
        }
        if resident.get().0.fields().can_replay()
            && let Some(front) = recv.storage.prepare_pop()
        {
            let schedule::Capacity::Available(mut work) =
                Budget::<Wire<'w, 'd, P>>::reserve(turn.app(), !first)
            else {
                ready.wake();
                break;
            };
            let item = front.pop();
            first = false;
            let source = &mut resident.get_mut().0;
            let next = match item {
                event::Completion::Data(data) => match reserve::replay(source) {
                    Ok(arm) => {
                        let (bytes, ()) = data.into_parts();
                        let mut backing = MaybeUninit::uninit();
                        let bytes = slot::Vacant::new(&mut backing).insert(bytes);
                        Input::<'w, 'd, P>::read(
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
                event::Completion::Control(value) => {
                    controls::replay::<_, _, Input<'w, 'd, P>, ()>(
                        source,
                        &mut recv,
                        call.writer.pending,
                        value,
                        driver,
                    )
                }
            };
            if let Some(next) = next {
                let _ = writer::received::<P::Id, P::App>(
                    resident,
                    recv,
                    Err(next),
                    &mut call,
                    egress,
                    driver,
                );
            }
            continue;
        }
        if resident.get().0.fields().terminal.is_pending() {
            if resident.get().0.fields().terminal.has_send() {
                call.writer.pending.bound(recv.rearm.key()).wake();
            }
            if writer::received::<P::Id, P::App>(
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
    P: topology::Spec<'w, 'd>,
    T: controls::Control<'d>,
    K: route::Selection,
>(
    listener: pin::Pin<&mut Listener<'watch, 'w, 'd, P>>,
    member: Member<'event, 'd, Entry<'d, kind::Recv, Item<T>>, K>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) {
    let (token, flow, value) = member.take().0.into_batch();
    let this = listener.project();
    let keys = this.owner.pool.keys;
    let (slab, egress, mut call) = listener::Dispatch::parts(this, turn);
    if let Ok(key) = keys.parse(token)
        && let Ok((mut resident, mut recv)) = slab.try_entry(key.connection())
    {
        if let Some(next) = controls::control::<true, _, _, Input<'w, 'd, P>, (), T>(
            (&mut resident.get_mut().0, &mut recv, call.writer.pending),
            (token, flow, value),
            driver,
        ) {
            let _ = writer::received::<P::Id, P::App>(
                resident,
                recv,
                Err(next),
                &mut call,
                egress,
                driver,
            );
        }
        return;
    }
    driver.received(token, flow, value.result());
}
