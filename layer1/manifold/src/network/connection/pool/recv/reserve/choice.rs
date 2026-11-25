use dope_core::driver::route::Identity;

use crate::network::connection::{
    event,
    pool::recv::{self, delivery, input, storage, storage::queue::Write},
    slot::{self, recv::Prepared},
};
use crate::network::wire::{
    self,
    receive::{self, mode, reserve::{self, Immediate, Try, Waiting}},
    terminal,
};

pub trait Choice<W: wire::Spec>: Sized + storage::raw::Mode {
    fn reserve<'a, 'storage: 'a, 'w, 'd: 'w + 'storage, ID: Identity + 'w, M>(
        runtime: &'a mut W::Runtime<'w, 'd, ID>,
        storage: &'a mut Self::Bound<'storage, 'd, input::Receipt<W, M>>,
        rearm: &'a mut recv::Rearm<'_, 'd, ID>,
        engine: &'a mut slot::Engine<'d, ID, W>,
        end: terminal::Both<'a, terminal::Error<'w, W>>,
        wire: &'a mut W::Connection<'w, ID>,
        send: Option<&'a mut W::SendStorage<'w>>,
        event: event::Data<'d, input::Receipt<W, M>>,
        arm: bool,
    ) -> super::Reservation<'a, 'w, 'd, ID, W, M>
    where
        W: 'w + 'd,
        M: input::Mode<W, Ingress = Self>,
        input::Receipt<W, M>: 'storage;
}

fn immediate<'a, 'w, 'd: 'w, ID: Identity + 'w, W, M>(
    runtime: &'a mut W::Runtime<'w, 'd, ID>,
    rearm: &'a mut recv::Rearm<'_, 'd, ID>,
    engine: &'a mut slot::Engine<'d, ID, W>,
    end: terminal::Both<'a, terminal::Error<'w, W>>,
    wire: &'a mut W::Connection<'w, ID>,
    event: event::Data<'d, input::Receipt<W, M>>,
    arm: bool,
    credit: <M::Ingress as mode::Flag>::Binding<'a, 'd, ID>,
) -> super::Reservation<'a, 'w, 'd, ID, W, M>
where
    W: wire::Spec + 'w + 'd,
    M: input::Mode<W>,
    <W::Receive as receive::Policy<W>>::Reserve: Immediate<W>,
    input::Receipt<W, M>: 'a,
{
    let transaction =
        <<W::Receive as receive::Policy<W>>::Reserve as Immediate<W>>::reserve(wire, runtime);
    Ok(delivery::Data::ready(engine, end, transaction, credit, arm, rearm.reborrow(), event))
}

impl<W> Choice<W> for mode::Disabled
where
    W: wire::Spec,
    <W::Receive as receive::Policy<W>>::Reserve: Immediate<W>,
{
    fn reserve<'a, 'storage: 'a, 'w, 'd: 'w + 'storage, ID: Identity + 'w, M>(
        runtime: &'a mut W::Runtime<'w, 'd, ID>,
        _: &'a mut <mode::Disabled as storage::raw::Mode>::Bound<'storage, 'd, input::Receipt<W, M>>,
        rearm: &'a mut recv::Rearm<'_, 'd, ID>,
        engine: &'a mut slot::Engine<'d, ID, W>,
        end: terminal::Both<'a, terminal::Error<'w, W>>,
        wire: &'a mut W::Connection<'w, ID>,
        _: Option<&'a mut W::SendStorage<'w>>,
        event: event::Data<'d, input::Receipt<W, M>>,
        arm: bool,
    ) -> super::Reservation<'a, 'w, 'd, ID, W, M>
    where
        W: 'w + 'd,
        M: input::Mode<W, Ingress = mode::Disabled>,
        input::Receipt<W, M>: 'storage,
    {
        immediate::<ID, W, M>(runtime, rearm, engine, end, wire, event, arm, mode::Direct::NEW)
    }
}

impl<W> Choice<W> for mode::Parking
where
    W: wire::Spec,
    <W::Receive as receive::Policy<W>>::Reserve: Immediate<W>,
{
    fn reserve<'a, 'storage: 'a, 'w, 'd: 'w + 'storage, ID: Identity + 'w, M>(
        runtime: &'a mut W::Runtime<'w, 'd, ID>,
        _: &'a mut <mode::Parking as storage::raw::Mode>::Bound<'storage, 'd, input::Receipt<W, M>>,
        rearm: &'a mut recv::Rearm<'_, 'd, ID>,
        engine: &'a mut slot::Engine<'d, ID, W>,
        end: terminal::Both<'a, terminal::Error<'w, W>>,
        wire: &'a mut W::Connection<'w, ID>,
        _: Option<&'a mut W::SendStorage<'w>>,
        event: event::Data<'d, input::Receipt<W, M>>,
        arm: bool,
    ) -> super::Reservation<'a, 'w, 'd, ID, W, M>
    where
        W: 'w + 'd,
        M: input::Mode<W, Ingress = mode::Parking>,
        input::Receipt<W, M>: 'storage,
    {
        immediate::<ID, W, M>(runtime, rearm, engine, end, wire, event, arm, mode::Direct::NEW)
    }
}

impl<W> Choice<W> for mode::Enabled
where
    W: wire::Spec,
    <W::Receive as receive::Policy<W>>::Reserve: Immediate<W>,
{
    fn reserve<'a, 'storage: 'a, 'w, 'd: 'w + 'storage, ID: Identity + 'w, M>(
        runtime: &'a mut W::Runtime<'w, 'd, ID>,
        storage: &'a mut <mode::Enabled as storage::raw::Mode>::Bound<'storage, 'd, input::Receipt<W, M>>,
        rearm: &'a mut recv::Rearm<'_, 'd, ID>,
        engine: &'a mut slot::Engine<'d, ID, W>,
        end: terminal::Both<'a, terminal::Error<'w, W>>,
        wire: &'a mut W::Connection<'w, ID>,
        _: Option<&'a mut W::SendStorage<'w>>,
        event: event::Data<'d, input::Receipt<W, M>>,
        arm: bool,
    ) -> super::Reservation<'a, 'w, 'd, ID, W, M>
    where
        W: 'w + 'd,
        M: input::Mode<W, Ingress = mode::Enabled>,
        input::Receipt<W, M>: 'storage,
    {
        immediate::<ID, W, M>(runtime, rearm, engine, end, wire, event, arm, storage.get())
    }
}

impl<W, R> Choice<W> for mode::Waiting<R>
where
    W: wire::Spec,
    R: Try<W>,
    W::Receive: receive::Policy<W, Reserve = Waiting<R>>,
{
    fn reserve<'a, 'storage: 'a, 'w, 'd: 'w + 'storage, ID: Identity + 'w, M>(
        runtime: &'a mut W::Runtime<'w, 'd, ID>,
        storage: &'a mut <mode::Waiting<R> as storage::raw::Mode>::Bound<'storage, 'd, input::Receipt<W, M>>,
        rearm: &'a mut recv::Rearm<'_, 'd, ID>,
        engine: &'a mut slot::Engine<'d, ID, W>,
        end: terminal::Both<'a, terminal::Error<'w, W>>,
        wire: &'a mut W::Connection<'w, ID>,
        send: Option<&'a mut W::SendStorage<'w>>,
        event: event::Data<'d, input::Receipt<W, M>>,
        mut arm: bool,
    ) -> super::Reservation<'a, 'w, 'd, ID, W, M>
    where
        W: 'w + 'd,
        M: input::Mode<W, Ingress = mode::Waiting<R>>,
        input::Receipt<W, M>: 'storage,
    {
        let credit = storage.get();
        match R::try_reserve(wire, send, runtime) {
            reserve::Outcome::Ready(transaction) => Ok(delivery::Data::ready(
                engine, end, transaction, credit, arm, rearm.reborrow(), event,
            )),
            reserve::Outcome::Failed(cause) => {
                let ((), captured) = end.terminal((), terminal::Terminal::Failed(cause)).into_parts();
                Prepared::<ID, W, mode::Waiting<R>>::capture(engine, &mut arm, captured);
                drop(event);
                if arm {
                    rearm.queue();
                }
                Err(event::Disposition::Control(event::ControlRecv::NoChunk))
            }
            reserve::Outcome::Blocked(block) => {
                let pending = credit.arm(
                    rearm.key().target().dispatch(), engine.ready_handle().target(),
                ).map_err(|cause| event::Disposition::Parked(event::ParkRecv::Failed(
                    event::ParkError::Credit(cause),
                )))?;
                engine.operations.recv.pause();
                let cancel = engine.operations.recv.has_cancel();
                let reg = reserve::Wait::register(block, pending)
                    .map_err(|cause| event::Disposition::Parked(event::ParkRecv::Failed(
                        event::ParkError::Register(cause),
                    )))?;
                let parked = match storage.prepare_push() {
                    Some(vacant) => {
                        vacant.append(event::Kind::Data(event));
                        reserve::Registration::commit(reg);
                        if cancel {
                            rearm.queue();
                        }
                        event::ParkRecv::Deferred
                    }
                    None => {
                        drop(event);
                        event::ParkRecv::Failed(event::ParkError::Full)
                    }
                };
                Err(event::Disposition::Parked(parked))
            }
        }
    }
}
