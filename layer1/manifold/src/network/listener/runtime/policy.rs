use std::{ops::ControlFlow, pin};

use crate::app::receive::ingress::Admission as _;
use crate::network::connection::pool::recv::{delivery, storage::queue::Ops as _};
use crate::network::wire::receive::{Policy as _, batch, discard::Policy as _, reserve};
use crate::network::wire::terminal;
use input::Dispatch as _;

use crate::network::connection::pool::recv::input;

use crate::{
    app::receive::{End, Outcome},
    network::{
        connection::{
            egress,
            event::{self, ParkError},
            pool::pending,
            slot::types,
        },
        listener::{
            conn,
            handler::{self, failures},
            runtime::accept::Accept,
            writer::{self, deadline, memory, phase},
        },
        wire,
    },
};
use dope_core::driver::{self, retained::flight, route::Identity, schedule};

pub(in crate::network::listener) fn data<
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
    resident: writer::Resident<'a, 'w, 'd, ID, A>,
    mut recv: writer::Receive<'a, 'w, 'd, ID, A>,
    bytes: o3::mem::slot::Occupied<'bytes, dope_core::io::recv::Lease<'d>>,
    receipt: input::Receipt<A::Wire, A::Input>,
    arm: bool,
    work: <A::Input as Input<A::Wire>>::Work<'turn, 'd>,
    authority: &<A::Input as crate::app::receive::Resources>::Authority<'d>,
    app: pin::Pin<&mut A>,
    accept: pin::Pin<&mut Accept<'watch, 'd, ID>>,
    deadlines: &mut deadline::Schedule<'d, ID>,
    writes: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
    flights: &flight::Slots<'d, ID>,
    egress: &mut egress::Storage<
        'd,
        ID,
        writer::Payload<A::Egress>,
        A::EgressTag,
        { crate::network::listener::IOV_CAP },
        writer::Reserve<A::EgressMode>,
    >,
    runtime: &mut <A::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
) where
    A: handler::Application<'w, 'd, ID>,
    A::Input: Input<A::Wire>,
{
    let source = &resident.get().control;
    let paused = source.engine.operations.recv.is_paused();
    let cancel = source.engine.operations.recv.has_cancel();
    let quota;
    let parked;
    if let ControlFlow::Break(place) = recv.storage.park::<false>(paused, FRESH) {
        quota = work.empty();
        parked = match place {
            Ok(vacant) => {
                vacant.append(event::Completion::Data(event::Data::new(
                    bytes.into_inner(),
                    receipt,
                )));
                if cancel {
                    recv.rearm.queue();
                }
                event::ParkRecv::Deferred
            }
            Err(cause) => {
                drop(bytes);
                drop(receipt);
                event::ParkRecv::Failed(cause)
            }
        };
    } else {
        A::Input::read(
            resident, recv, bytes, receipt, arm, work, authority, app, accept, deadlines, writes,
            flights, egress, runtime, pending, turn, driver,
        );
        return;
    }
    drop(settle::<false, ID, A>(
        resident,
        recv,
        Err(event::Disposition::Parked(parked)),
        app,
        accept,
        deadlines,
        writes,
        flights,
        egress,
        runtime,
        pending,
        turn,
        driver,
    ));
    drop(quota);
}

pub(in crate::network::listener) fn native<
    'event,
    'a,
    'watch,
    'w: 'a,
    'd: 'w + 'event,
    const FRESH: bool,
    const EOF: bool,
    ID: Identity + 'd,
    A,
    T,
>(
    mut resident: writer::Resident<'a, 'w, 'd, ID, A>,
    mut recv: writer::Receive<'a, 'w, 'd, ID, A>,
    value: o3::mem::slot::Occupied<
        'event,
        dope_core::io::event::net::recv::Completion<'d, dope_core::driver::route::Route, T>,
    >,
    app: pin::Pin<&mut A>,
    accept: pin::Pin<&mut Accept<'watch, 'd, ID>>,
    deadlines: &mut deadline::Schedule<'d, ID>,
    writes: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
    flights: &flight::Slots<'d, ID>,
    egress: &mut egress::Storage<
        'd,
        ID,
        writer::Payload<A::Egress>,
        A::EgressTag,
        { crate::network::listener::IOV_CAP },
        writer::Reserve<A::EgressMode>,
    >,
    runtime: &mut <A::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
) where
    A: handler::Application<'w, 'd, ID>,
    T: crate::network::connection::pool::recv::receiver::observed::Control<'d, EOF>,
{
    use crate::network::connection::pool::recv::receiver::observed;
    let token = value.token();
    let flow = value.flow();
    let key = recv.rearm.key();
    let result = 'receive: {
        let source = &mut resident.get_mut().control;
        let (arm, end, paused, follows) = match observed::observe::<FRESH, EOF, ID, A::Wire, T>(
            source,
            pending.bound(key),
            token,
            flow,
        ) {
            Ok(Some(state)) => state,
            Ok(None) => {
                if T::REPORT_STOP {
                    driver.receive_result(token, flow, T::result(value.value()));
                }
                return;
            }
            Err(cause) => {
                driver.receive_result(token, flow, T::result(value.value()));
                drop(value);
                break 'receive Err(cause);
            }
        };
        match recv.storage.park::<true>(paused, follows) {
            ControlFlow::Continue(()) => {}
            ControlFlow::Break(Err(cause)) => {
                driver.receive_result(token, flow, T::result(value.value()));
                drop(value);
                break 'receive Err(event::Disposition::Parked(event::ParkRecv::Failed(cause)));
            }
            ControlFlow::Break(Ok(vacant)) => {
                vacant.append(T::queued(value.into_inner()));
                if source.engine.operations.recv.has_cancel() {
                    recv.rearm.queue();
                }
                break 'receive Err(event::Disposition::Parked(event::ParkRecv::Deferred));
            }
        }
        let (_, _, payload) = value.into_inner().into_parts();
        match T::apply::<FRESH, ID, A::Wire>(
            payload,
            source,
            &mut recv.rearm,
            token,
            flow,
            arm,
            end,
            driver,
        ) {
            Ok(Some(next)) => Err(event::Disposition::Control(next)),
            Ok(None) => return,
            Err(cause) => Err(cause),
        }
    };
    drop(settle::<false, ID, A>(
        resident, recv, result, app, accept, deadlines, writes, flights, egress, runtime, pending,
        turn, driver,
    ));
}

enum Control {
    Eof,
    Cancelled,
    NoChunk,
    Discarded(bool),
}

impl<W, I> Input<W> for I
where
    W: input::Execution,
    I: crate::app::receive::Batch
        + crate::app::receive::Mode<W>
        + input::Mode<W, Kind = input::Borrowed>,
{
    type Work<'turn, 'd: 'turn>
        = schedule::app::batch::Reserved<'turn, 'd, batch::Capacity<'d, W>>
    where
        W: 'd;

    fn read<'a, 'bytes, 'turn, 'watch, 'w: 'a, 'd: 'w + 'bytes + 'turn, ID: Identity + 'd, A>(
        mut resident: writer::Resident<'a, 'w, 'd, ID, A>,
        mut recv: writer::Receive<'a, 'w, 'd, ID, A>,
        mut bytes: o3::mem::slot::Occupied<'bytes, dope_core::io::recv::Lease<'d>>,
        receipt: input::Receipt<W, Self>,
        mut arm: bool,
        work: Self::Work<'turn, 'd>,
        _authority: &Self::Authority<'d>,
        app: pin::Pin<&mut A>,
        accept: pin::Pin<&mut Accept<'watch, 'd, ID>>,
        deadlines: &mut deadline::Schedule<'d, ID>,
        writes: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
        flights: &flight::Slots<'d, ID>,
        egress: &mut egress::Storage<
            'd,
            ID,
            writer::Payload<A::Egress>,
            A::EgressTag,
            { crate::network::listener::IOV_CAP },
            writer::Reserve<A::EgressMode>,
        >,
        runtime: &mut W::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) where
        W: 'w + 'd,
        A: handler::Application<'w, 'd, ID, Wire = W, Input = Self>,
    {
        let control = &mut resident.get_mut().control;
        let ready = control.engine.establish.ready_handle();
        let admission = if control.engine.operations.lifecycle.close.is_discarded() {
            terminal::Admission::Closed
        } else {
            control
                .terminal
                .both(&mut control.engine.operations.recv, ready, &mut arm)
        };
        let end = match admission {
            terminal::Admission::Open(end) => end,
            terminal::Admission::Closed => {
                let quota = work.empty();
                drop(bytes);
                drop(receipt);
                if arm {
                    recv.rearm.queue();
                }
                let done = Err(event::Disposition::Control(event::ControlRecv::Discarded {
                    finished: false,
                }));
                drop(settle::<false, ID, A>(
                    resident, recv, done, app, accept, deadlines, writes, flights, egress, runtime,
                    pending, turn, driver,
                ));
                drop(quota);
                return;
            }
        };
        let send = if control.engine.operations.sending.is_inflight() {
            None
        } else {
            Some(&mut control.send)
        };
        let quota;
        {
            let (input, remaining) = 'reserve: {
                let quota;
                let done;
                match Self::Ingress::reserve::<ID>(&mut control.wire, send, runtime) {
                    reserve::Outcome::Ready(transaction) => {
                        break 'reserve delivery::borrowed::<ID, W>(
                            &mut control.engine.discard,
                            end,
                            transaction,
                            bytes.get_mut(),
                            work,
                        );
                    }
                    reserve::Outcome::Blocked(block) => {
                        drop(end);
                        quota = work.empty();
                        let parked = Self::Ingress::wait(
                            block,
                            &mut recv.storage,
                            &mut recv.rearm,
                            &mut control.engine,
                            event::Data::new(bytes.into_inner(), receipt),
                        );
                        done = Err(event::Disposition::Parked(parked));
                    }
                    reserve::Outcome::Failed(cause) => {
                        quota = work.empty();
                        end.terminal(terminal::Terminal::Failed(cause.into()));
                        drop(bytes);
                        drop(receipt);
                        if arm {
                            recv.rearm.queue();
                        }
                        done = Err(event::Disposition::Control(event::ControlRecv::NoChunk));
                    }
                }
                drop(settle::<false, ID, A>(
                    resident, recv, done, app, accept, deadlines, writes, flights, egress, runtime,
                    pending, turn, driver,
                ));
                drop(quota);
                return;
            };
            quota = remaining;
            if arm {
                recv.rearm.queue();
            }
            match input {
                Ok(input) => borrowed(
                    resident, recv, input, app, accept, deadlines, writes, flights, egress,
                    runtime, pending, turn, driver,
                ),
                Err(cause) => {
                    let done = Err(event::Disposition::Control(cause));
                    drop(settle::<false, ID, A>(
                        resident, recv, done, app, accept, deadlines, writes, flights, egress,
                        runtime, pending, turn, driver,
                    ));
                }
            }
        }

        drop(bytes);
        drop(receipt);
        drop(quota);
    }
}

impl<W: input::Execution, const G: bool> Input<W> for crate::app::receive::Scoped<G> {
    type Work<'turn, 'd: 'turn>
        = crate::app::receive::ingress::Single<'turn, 'd>
    where
        W: 'd;

    fn read<'a, 'bytes, 'turn, 'watch, 'w: 'a, 'd: 'w + 'bytes + 'turn, ID: Identity + 'd, A>(
        mut resident: writer::Resident<'a, 'w, 'd, ID, A>,
        mut recv: writer::Receive<'a, 'w, 'd, ID, A>,
        bytes: o3::mem::slot::Occupied<'bytes, dope_core::io::recv::Lease<'d>>,
        receipt: input::Receipt<W, Self>,
        mut arm: bool,
        _work: Self::Work<'turn, 'd>,
        authority: &Self::Authority<'d>,
        app: pin::Pin<&mut A>,
        accept: pin::Pin<&mut Accept<'watch, 'd, ID>>,
        deadlines: &mut deadline::Schedule<'d, ID>,
        writes: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
        flights: &flight::Slots<'d, ID>,
        egress: &mut egress::Storage<
            'd,
            ID,
            writer::Payload<A::Egress>,
            A::EgressTag,
            { crate::network::listener::IOV_CAP },
            writer::Reserve<A::EgressMode>,
        >,
        runtime: &mut W::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) where
        W: 'w + 'd,
        A: handler::Application<'w, 'd, ID, Wire = W, Input = Self>,
    {
        let control = &mut resident.get_mut().control;
        let ready = control.engine.establish.ready_handle();
        let admission = if control.engine.operations.lifecycle.close.is_discarded() {
            terminal::Admission::Closed
        } else {
            control
                .terminal
                .both(&mut control.engine.operations.recv, ready, &mut arm)
        };
        let end = match admission {
            terminal::Admission::Open(end) => end,
            terminal::Admission::Closed => {
                drop(bytes);
                drop(receipt);
                if arm {
                    recv.rearm.queue();
                }
                let done = Err(event::Disposition::Control(event::ControlRecv::Discarded {
                    finished: false,
                }));
                drop(settle::<false, ID, A>(
                    resident, recv, done, app, accept, deadlines, writes, flights, egress, runtime,
                    pending, turn, driver,
                ));
                return;
            }
        };
        let send = if control.engine.operations.sending.is_inflight() {
            None
        } else {
            Some(&mut control.send)
        };
        let input = 'reserve: {
            let done;
            match Self::Ingress::reserve::<ID>(&mut control.wire, send, runtime) {
                reserve::Outcome::Ready(transaction) => {
                    break 'reserve delivery::scoped::<ID, W>(
                        &mut control.engine.discard,
                        end,
                        transaction,
                        bytes.into_inner(),
                    );
                }
                reserve::Outcome::Blocked(block) => {
                    drop(end);
                    let parked = Self::Ingress::wait(
                        block,
                        &mut recv.storage,
                        &mut recv.rearm,
                        &mut control.engine,
                        event::Data::new(bytes.into_inner(), receipt),
                    );
                    done = Err(event::Disposition::Parked(parked));
                }
                reserve::Outcome::Failed(cause) => {
                    end.terminal(terminal::Terminal::Failed(cause.into()));
                    drop(bytes);
                    drop(receipt);
                    if arm {
                        recv.rearm.queue();
                    }
                    done = Err(event::Disposition::Control(event::ControlRecv::NoChunk));
                }
            }
            drop(settle::<false, ID, A>(
                resident, recv, done, app, accept, deadlines, writes, flights, egress, runtime,
                pending, turn, driver,
            ));
            return;
        };
        if arm {
            recv.rearm.queue();
        }
        match input {
            Ok(input) => scoped(
                resident, recv, input, authority, app, accept, deadlines, writes, flights, egress,
                runtime, pending, turn, driver,
            ),
            Err(cause) => {
                let done = Err(event::Disposition::Control(cause));
                drop(settle::<false, ID, A>(
                    resident, recv, done, app, accept, deadlines, writes, flights, egress, runtime,
                    pending, turn, driver,
                ));
            }
        }
        drop(receipt);
    }

    fn replay<'a, 'w: 'a, 'd: 'w, ID: Identity + 'd, A>(
        resident: &mut writer::Resident<'a, 'w, 'd, ID, A>,
        authority: &Self::Authority<'d>,
        app: pin::Pin<&mut A>,
        deadlines: &mut deadline::Schedule<'d, ID>,
        writes: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
        flights: &flight::Slots<'d, ID>,
        egress: &mut egress::Storage<
            'd,
            ID,
            writer::Payload<A::Egress>,
            A::EgressTag,
            { crate::network::listener::IOV_CAP },
            writer::Reserve<A::EgressMode>,
        >,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Local<'d>,
    ) -> Option<Outcome>
    where
        W: 'w + 'd,
        A: handler::Application<'w, 'd, ID, Wire = W, Input = Self>,
    {
        let (connection, storage) = resident.split();
        let mut chunk = storage.occupied()?;
        let done = scoped_call(
            &mut **connection,
            chunk.get_mut(),
            authority,
            app,
            deadlines,
            writes,
            flights,
            egress,
            pending,
            turn,
            driver,
        );
        if done.is_some() {
            chunk.clear();
        }
        done
    }
}

impl<W: input::Execution, R: Default> Input<W> for crate::app::receive::Owned<R>
where
    <W::Receive as wire::receive::Policy<W>>::Credit: delivery::Ownership<W>,
{
    type Work<'turn, 'd: 'turn>
        = crate::app::receive::ingress::Single<'turn, 'd>
    where
        W: 'd;

    fn read<'a, 'bytes, 'turn, 'watch, 'w: 'a, 'd: 'w + 'bytes + 'turn, ID: Identity + 'd, A>(
        mut resident: writer::Resident<'a, 'w, 'd, ID, A>,
        mut recv: writer::Receive<'a, 'w, 'd, ID, A>,
        mut bytes: o3::mem::slot::Occupied<'bytes, dope_core::io::recv::Lease<'d>>,
        receipt: input::Receipt<W, Self>,
        mut arm: bool,
        _work: Self::Work<'turn, 'd>,
        _authority: &Self::Authority<'d>,
        app: pin::Pin<&mut A>,
        accept: pin::Pin<&mut Accept<'watch, 'd, ID>>,
        deadlines: &mut deadline::Schedule<'d, ID>,
        writes: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
        flights: &flight::Slots<'d, ID>,
        egress: &mut egress::Storage<
            'd,
            ID,
            writer::Payload<A::Egress>,
            A::EgressTag,
            { crate::network::listener::IOV_CAP },
            writer::Reserve<A::EgressMode>,
        >,
        runtime: &mut W::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) where
        W: 'w + 'd,
        A: handler::Application<'w, 'd, ID, Wire = W, Input = Self>,
    {
        let key = recv.rearm.key();
        let control = &mut resident.get_mut().control;
        let ready = control.engine.establish.ready_handle();
        let admission = if control.engine.operations.lifecycle.close.is_discarded() {
            terminal::Admission::Closed
        } else {
            control
                .terminal
                .both(&mut control.engine.operations.recv, ready, &mut arm)
        };
        let end = match admission {
            terminal::Admission::Open(end) => end,
            terminal::Admission::Closed => {
                drop(bytes);
                drop(receipt);
                if arm {
                    recv.rearm.queue();
                }
                let done = Err(event::Disposition::Control(event::ControlRecv::Discarded {
                    finished: false,
                }));
                drop(settle::<false, ID, A>(
                    resident, recv, done, app, accept, deadlines, writes, flights, egress, runtime,
                    pending, turn, driver,
                ));
                return;
            }
        };
        let send = if control.engine.operations.sending.is_inflight() {
            None
        } else {
            Some(&mut control.send)
        };
        let input = 'reserve: {
            let done;
            match Self::Ingress::reserve::<ID>(&mut control.wire, send, runtime) {
                reserve::Outcome::Ready(transaction) => {
                    break 'reserve ({
                        let (remaining, finished) =
                            <W::Receive as wire::receive::Policy<W>>::Discard::consume(
                                &mut control.engine.discard,
                                bytes.get_mut(),
                            );
                        if remaining.is_zero() {
                            drop(bytes);
                            drop(transaction);
                            drop(end);
                            Err(event::ControlRecv::Discarded { finished })
                        } else {
                            match <<W::Receive as wire::receive::Policy<W>>::Credit as delivery::Ownership<W>>::arm::<ID>(
                        Self::Ingress::binding(&recv.storage), key.target().dispatch(), ready.target(),
                    ) {
                        Ok(credit) => {
                            let item = W::Receive::read_lease::<ID>(transaction, bytes.into_inner(), end);
                            <<W::Receive as wire::receive::Policy<W>>::Credit as delivery::Ownership<W>>::finish::<ID>(
                                credit, item, &mut control.engine.operations.recv, &mut arm,
                            )
                        }
                        Err(cause) => {
                            drop(bytes);
                            drop(transaction);
                            drop(end);
                            Err(event::ControlRecv::Credit(cause))
                        }
                    }
                        }
                    });
                }
                reserve::Outcome::Blocked(block) => {
                    drop(end);
                    let parked = Self::Ingress::wait(
                        block,
                        &mut recv.storage,
                        &mut recv.rearm,
                        &mut control.engine,
                        event::Data::new(bytes.into_inner(), receipt),
                    );
                    done = Err(event::Disposition::Parked(parked));
                }
                reserve::Outcome::Failed(cause) => {
                    end.terminal(terminal::Terminal::Failed(cause.into()));
                    drop(bytes);
                    drop(receipt);
                    if arm {
                        recv.rearm.queue();
                    }
                    done = Err(event::Disposition::Control(event::ControlRecv::NoChunk));
                }
            }
            drop(settle::<false, ID, A>(
                resident, recv, done, app, accept, deadlines, writes, flights, egress, runtime,
                pending, turn, driver,
            ));
            return;
        };
        if arm {
            recv.rearm.queue();
        }
        match input {
            Ok(input) => owned(
                resident, recv, input, app, accept, deadlines, writes, flights, egress, runtime,
                pending, turn, driver,
            ),
            Err(cause) => {
                let done = Err(event::Disposition::Control(cause));
                drop(settle::<false, ID, A>(
                    resident, recv, done, app, accept, deadlines, writes, flights, egress, runtime,
                    pending, turn, driver,
                ));
            }
        }
        drop(receipt);
    }
}

pub(in crate::network::listener) trait Input<W: wire::Spec>:
    crate::app::receive::Mode<W>
{
    type Work<'turn, 'd: 'turn>: crate::app::receive::ingress::Admission<'turn, 'd>
    where
        W: 'd;

    fn read<'a, 'bytes, 'turn, 'watch, 'w: 'a, 'd: 'w + 'bytes + 'turn, ID: Identity + 'd, A>(
        resident: writer::Resident<'a, 'w, 'd, ID, A>,
        recv: writer::Receive<'a, 'w, 'd, ID, A>,
        bytes: o3::mem::slot::Occupied<'bytes, dope_core::io::recv::Lease<'d>>,
        receipt: input::Receipt<W, Self>,
        arm: bool,
        work: Self::Work<'turn, 'd>,
        authority: &Self::Authority<'d>,
        app: pin::Pin<&mut A>,
        accept: pin::Pin<&mut Accept<'watch, 'd, ID>>,
        deadlines: &mut deadline::Schedule<'d, ID>,
        writes: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
        flights: &flight::Slots<'d, ID>,
        egress: &mut egress::Storage<
            'd,
            ID,
            writer::Payload<A::Egress>,
            A::EgressTag,
            { crate::network::listener::IOV_CAP },
            writer::Reserve<A::EgressMode>,
        >,
        runtime: &mut W::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) where
        W: 'w + 'd,
        A: handler::Application<'w, 'd, ID, Wire = W, Input = Self>;

    fn replay<'a, 'w: 'a, 'd: 'w, ID: Identity + 'd, A>(
        _: &mut writer::Resident<'a, 'w, 'd, ID, A>,
        _: &Self::Authority<'d>,
        _: pin::Pin<&mut A>,
        _: &mut deadline::Schedule<'d, ID>,
        _: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
        _: &flight::Slots<'d, ID>,
        _: &mut egress::Storage<
            'd,
            ID,
            writer::Payload<A::Egress>,
            A::EgressTag,
            { crate::network::listener::IOV_CAP },
            writer::Reserve<A::EgressMode>,
        >,
        _: &pending::Queue<'d, ID>,
        _: schedule::Turn<'_, 'd>,
        _: &mut driver::Local<'d>,
    ) -> Option<Outcome>
    where
        W: 'w + 'd,
        A: handler::Application<'w, 'd, ID, Wire = W, Input = Self>,
    {
        None
    }
}

fn scoped_call<'w, 'd: 'w, ID: Identity + 'd, A>(
    connection: &mut types::Connection<
        'w,
        'd,
        ID,
        A::Wire,
        conn::State<'d, ID, A::Conn, A::Egress, A::EgressTag>,
    >,
    chunk: &mut wire::receive::Chunk<'w, 'd, A::Wire, wire::receive::mode::Disabled>,
    authority: &o3::buffer::resident::Budget<'d>,
    mut app: pin::Pin<&mut A>,
    deadlines: &mut deadline::Schedule<'d, ID>,
    writes: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
    flights: &flight::Slots<'d, ID>,
    egress: &mut egress::Storage<
        'd,
        ID,
        writer::Payload<A::Egress>,
        A::EgressTag,
        { crate::network::listener::IOV_CAP },
        writer::Reserve<A::EgressMode>,
    >,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut driver::Local<'d>,
) -> Option<Outcome>
where
    A: handler::Application<'w, 'd, ID>,
    A::Input: input::Mode<A::Wire, Kind = input::Scoped>,
{
    let types::Connection {
        control: source,
        state,
    } = connection;
    let key = source.key();
    if source.terminal.has_send() {
        pending.bound(key).wake();
    }
    let conn::State {
        conn: app_state,
        admission: _,
        control: state,
    } = state;
    let (_, queue) = egress.lanes.bind_mut(key);
    let mut scope = conn::Ctx {
        schedule: source.has_owner().then_some(&mut *deadlines),
        source,
        state,
        writes,
        slots: flights,
        pending: pending.bound(key),
        queue,
        work: turn.app(),
    };
    if let Some(schedule) = scope.schedule.as_deref_mut() {
        schedule.progress(scope.source, driver.driver_ref().clock().now());
    }
    let done = match wire::receive::scoped::Input::try_new(chunk, authority) {
        Ok(input) => A::receive::<
            <<<A::Wire as wire::Spec>::Receive as wire::receive::Policy<A::Wire>>::Batch<'_>
                as wire::receive::raw::Batch<'_>>::Item,
        >(app.as_mut(), app_state, scope, input, driver),
        Err(cause) => Ok(Outcome::Failed(crate::app::receive::Failure::Input(cause))),
    };
    match done {
        Ok(done) => Some(done),
        Err(pending) => {
            drop(pending);
            None
        }
    }
}

pub(in crate::network::listener) fn pending_chunk<'a, 'watch, 'w, 'd: 'w, ID: Identity + 'd, A>(
    mut resident: writer::Resident<'a, 'w, 'd, ID, A>,
    mut recv: writer::Receive<'a, 'w, 'd, ID, A>,
    mut app: pin::Pin<&mut A>,
    accept: pin::Pin<&mut Accept<'watch, 'd, ID>>,
    deadlines: &mut deadline::Schedule<'d, ID>,
    writes: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
    flights: &flight::Slots<'d, ID>,
    egress: &mut egress::Storage<
        'd,
        ID,
        writer::Payload<A::Egress>,
        A::EgressTag,
        { crate::network::listener::IOV_CAP },
        writer::Reserve<A::EgressMode>,
    >,
    runtime: &mut <A::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
) where
    A: handler::Application<'w, 'd, ID>,
{
    let key = recv.rearm.key();
    let (lane, queue) = egress.lanes.bind_mut(key);
    let unheld = {
        let types::Connection {
            control: source,
            state,
        } = &mut **resident.get_mut();
        source.engine.operations.recv.pause();
        if source.terminal.is_read_done() && source.engine.operations.recv.has_cancel() {
            recv.rearm.queue();
        } else {
            recv.rearm.remove();
        }
        source.io().ready_handle().activate();
        let conn::State {
            conn: app_state,
            admission: _,
            control: state,
        } = state;
        let scope = conn::Ctx {
            schedule: source.has_owner().then_some(&mut *deadlines),
            source,
            state,
            writes: &mut *writes,
            slots: flights,
            pending: pending.bound(key),
            queue,
            work: turn.reborrow().app(),
        };
        phase::advance(
            app.as_mut(),
            app_state,
            scope,
            lane,
            &egress.flights,
            phase::Wake::Io,
            driver.context(),
        )
    };
    if phase::current(
        &mut resident,
        &mut recv,
        app.as_ref(),
        queue,
        pending.bound(key),
        unheld,
    ) {
        drop(writer::close(
            resident, recv, writes, app, accept, deadlines, flights, egress, runtime, pending,
            turn, driver,
        ));
    }
}

pub(super) fn scoped<'a, 'watch, 'w, 'd: 'w, ID: Identity + 'd, A>(
    mut resident: writer::Resident<'a, 'w, 'd, ID, A>,
    recv: writer::Receive<'a, 'w, 'd, ID, A>,
    mut chunk: wire::receive::Chunk<'w, 'd, A::Wire, wire::receive::mode::Disabled>,
    authority: &o3::buffer::resident::Budget<'d>,
    mut app: pin::Pin<&mut A>,
    accept: pin::Pin<&mut Accept<'watch, 'd, ID>>,
    deadlines: &mut deadline::Schedule<'d, ID>,
    writes: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
    flights: &flight::Slots<'d, ID>,
    egress: &mut egress::Storage<
        'd,
        ID,
        writer::Payload<A::Egress>,
        A::EgressTag,
        { crate::network::listener::IOV_CAP },
        writer::Reserve<A::EgressMode>,
    >,
    runtime: &mut <A::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
) where
    A: handler::Application<'w, 'd, ID>,
    A::Input: input::Mode<A::Wire, Kind = input::Scoped>,
{
    let done = scoped_call(
        &mut **resident.get_mut(),
        &mut chunk,
        authority,
        app.as_mut(),
        deadlines,
        writes,
        flights,
        egress,
        pending,
        turn.reborrow(),
        driver.context(),
    );
    if let Some(done) = done {
        drop(chunk);
        drop(settle::<false, ID, A>(
            resident,
            recv,
            Ok(done),
            app,
            accept,
            deadlines,
            writes,
            flights,
            egress,
            runtime,
            pending,
            turn,
            driver,
        ));
    } else if let Some(tail) = resident.split().1.vacant() {
        tail.insert(chunk);
        pending_chunk(
            resident, recv, app, accept, deadlines, writes, flights, egress, runtime, pending,
            turn, driver,
        );
    } else {
        drop(chunk);
        drop(settle::<false, ID, A>(
            resident,
            recv,
            Err(event::Disposition::Parked(event::ParkRecv::Failed(
                ParkError::Occupied,
            ))),
            app,
            accept,
            deadlines,
            writes,
            flights,
            egress,
            runtime,
            pending,
            turn,
            driver,
        ));
    }
}

pub(in crate::network::listener) fn settle<
    'a,
    'watch,
    'w,
    'd: 'w,
    const RESUME: bool,
    ID: Identity + 'd,
    A,
>(
    mut resident: writer::Resident<'a, 'w, 'd, ID, A>,
    mut recv: writer::Receive<'a, 'w, 'd, ID, A>,
    next: Result<Outcome, event::Disposition>,
    mut app: pin::Pin<&mut A>,
    accept: pin::Pin<&mut Accept<'watch, 'd, ID>>,
    deadlines: &mut deadline::Schedule<'d, ID>,
    writes: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
    flights: &flight::Slots<'d, ID>,
    egress: &mut egress::Storage<
        'd,
        ID,
        writer::Payload<A::Egress>,
        A::EgressTag,
        { crate::network::listener::IOV_CAP },
        writer::Reserve<A::EgressMode>,
    >,
    runtime: &mut <A::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
) -> Option<(
    writer::Resident<'a, 'w, 'd, ID, A>,
    writer::Receive<'a, 'w, 'd, ID, A>,
)>
where
    A: handler::Application<'w, 'd, ID>,
{
    use crate::network::wire::terminal::Receive;
    let key = recv.rearm.key();
    let (lane, queue) = egress.lanes.bind_mut(key);
    let mut after_eof = false;
    let unheld = 'finish: {
        let types::Connection {
            control: source,
            state,
        } = &mut **resident.get_mut();
        let conn::State {
            conn: app_state,
            admission: _,
            control: state,
        } = state;
        let mut scope = conn::Ctx {
            schedule: source.has_owner().then_some(&mut *deadlines),
            source,
            state,
            writes: &mut *writes,
            slots: flights,
            pending: pending.bound(key),
            queue,
            work: turn.reborrow().app(),
        };
        let wake = match next {
            Ok(done @ (Outcome::Continue | Outcome::CloseAfter)) => {
                match scope.source.terminal.finish_recv() {
                    Receive::Ended(end) => {
                        if scope.source.is_discarded() {
                            break 'finish None;
                        }
                        scope.source.end_discard();
                        scope.close_after();
                        A::eof(app.as_mut(), app_state, scope.reborrow(), end, driver.context());
                        after_eof = true;
                        Some(phase::Wake::Io)
                    }
                    Receive::Failed(cause) => {
                        <A::WireFailure as failures::Policy<'w, 'd, A, ID>>::wire_failed(
                            app.as_mut(),
                            app_state,
                            scope,
                            cause,
                        );
                        break 'finish None;
                    }
                    Receive::Idle if matches!(done, Outcome::CloseAfter) => {
                        scope.source.close_after();
                        None
                    }
                    Receive::Pending | Receive::Idle => Some(phase::Wake::Io),
                }
            }
            Ok(Outcome::Failed(cause)) => {
                if scope.source.terminal.has_send() {
                    scope.pending.wake();
                }
                match scope.source.terminal.finish_recv() {
                    Receive::Failed(error) => {
                        <A::WireFailure as failures::Policy<'w, 'd, A, ID>>::wire_failed(
                            app.as_mut(),
                            app_state,
                            scope,
                            error,
                        );
                    }
                    Receive::Pending => {
                        drop(scope);
                        return if RESUME { None } else { Some((resident, recv)) };
                    }
                    Receive::Ended(_) | Receive::Idle => {
                        scope.source.discard();
                        scope.state.fail(conn::Failure::Application(cause));
                    }
                }
                break 'finish None;
            }
            Err(event::Disposition::Control(next)) => {
                let next = match next {
                    event::ControlRecv::Failed(cause) => {
                        scope.state.fail(conn::Failure::Receive(cause));
                        break 'finish None;
                    }
                    event::ControlRecv::Credit(cause) => {
                        scope
                            .state
                            .fail(conn::Failure::Park(ParkError::Credit(cause)));
                        break 'finish None;
                    }
                    event::ControlRecv::Eof => Control::Eof,
                    event::ControlRecv::Cancelled => Control::Cancelled,
                    event::ControlRecv::NoChunk => Control::NoChunk,
                    event::ControlRecv::Discarded { finished } => Control::Discarded(finished),
                };
                if scope.source.terminal.has_send() {
                    scope.pending.wake();
                }
                match scope.source.terminal.finish_recv() {
                    Receive::Ended(end) => {
                        if scope.source.is_discarded() {
                            break 'finish None;
                        }
                        scope.source.end_discard();
                        scope.close_after();
                        A::eof(app.as_mut(), app_state, scope.reborrow(), end, driver.context());
                        after_eof = true;
                        Some(phase::Wake::Io)
                    }
                    Receive::Failed(cause) => {
                        <A::WireFailure as failures::Policy<'w, 'd, A, ID>>::wire_failed(
                            app.as_mut(),
                            app_state,
                            scope,
                            cause,
                        );
                        break 'finish None;
                    }
                    Receive::Pending => {
                        drop(scope);
                        return if RESUME { None } else { Some((resident, recv)) };
                    }
                    Receive::Idle => match next {
                        Control::Eof => {
                            if scope.source.is_discarded() || scope.source.terminal.is_done() {
                                break 'finish None;
                            }
                            scope.source.end_discard();
                            scope.close_after();
                            A::eof(app.as_mut(), app_state, scope.reborrow(), End::Read, driver.context());
                            Some(phase::Wake::Io)
                        }
                        Control::Cancelled => break 'finish None,
                        Control::NoChunk => Some(phase::Wake::Io),
                        Control::Discarded(finished) => {
                            if finished {
                                A::discarded(app.as_mut(), app_state, scope.reborrow(), driver.context());
                            }
                            Some(phase::Wake::Progress)
                        }
                    },
                }
            }
            Err(event::Disposition::Parked(event::ParkRecv::Closing)) => break 'finish None,
            Err(event::Disposition::Parked(event::ParkRecv::Failed(cause))) => {
                if scope.source.terminal.has_send() {
                    scope.pending.wake();
                }
                match scope.source.terminal.finish_recv() {
                    Receive::Failed(error) => {
                        <A::WireFailure as failures::Policy<'w, 'd, A, ID>>::wire_failed(
                            app.as_mut(),
                            app_state,
                            scope,
                            error,
                        );
                    }
                    Receive::Pending => {
                        drop(scope);
                        return if RESUME { None } else { Some((resident, recv)) };
                    }
                    Receive::Ended(_) | Receive::Idle => {
                        scope.source.discard();
                        scope.state.fail(conn::Failure::Park(cause));
                    }
                }
                break 'finish None;
            }
            Err(
                event::Disposition::Parked(event::ParkRecv::Deferred)
                | event::Disposition::Stale(_)
                | event::Disposition::Drop,
            ) => {
                drop(scope);
                return if RESUME { None } else { Some((resident, recv)) };
            }
        };
        Some(match wake {
            Some(wake) => phase::advance(
                app.as_mut(),
                app_state,
                scope,
                lane,
                &egress.flights,
                wake,
                driver.context(),
            ),
            None => None,
        })
    };
    let close = match unheld {
        Some(unheld) => phase::current(
            &mut resident,
            &mut recv,
            app.as_ref(),
            queue,
            pending.bound(key),
            unheld,
        ),
        None => true,
    };
    let live = if close {
        writer::close(
            resident, recv, writes, app, accept, deadlines, flights, egress, runtime, pending,
            turn, driver,
        )
    } else {
        Some((resident, recv))
    };
    if after_eof
        && let Some((resident, _)) = &live
        && resident.get().control.terminal.has_send()
    {
        pending.bound(key).wake();
    }
    if RESUME && !after_eof { None } else { live }
}

pub(super) fn borrowed<'a, 'input, 'watch, 'w: 'input, 'd: 'w, ID: Identity + 'd, A>(
    mut resident: writer::Resident<'a, 'w, 'd, ID, A>,
    recv: writer::Receive<'a, 'w, 'd, ID, A>,
    mut input: wire::receive::batch::Items<'input, A::Wire>,
    mut app: pin::Pin<&mut A>,
    accept: pin::Pin<&mut Accept<'watch, 'd, ID>>,
    deadlines: &mut deadline::Schedule<'d, ID>,
    writes: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
    flights: &flight::Slots<'d, ID>,
    egress: &mut egress::Storage<
        'd,
        ID,
        writer::Payload<A::Egress>,
        A::EgressTag,
        { crate::network::listener::IOV_CAP },
        writer::Reserve<A::EgressMode>,
    >,
    runtime: &mut <A::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
) where
    A: handler::Application<'w, 'd, ID>,
    A::Input: crate::network::connection::pool::recv::input::Mode<
            A::Wire,
            Kind = crate::network::connection::pool::recv::input::Borrowed,
        >,
{
    let key = recv.rearm.key();
    if resident.get().control.terminal.has_send() {
        pending.bound(key).wake();
    }
    let done = {
        let (_, queue) = egress.lanes.bind_mut(key);
        let types::Connection {
            control: source,
            state,
        } = &mut **resident.get_mut();
        let conn::State {
            conn: app_state,
            admission: _,
            control: state,
        } = state;
        let mut scope = conn::Ctx {
            schedule: source.has_owner().then_some(&mut *deadlines),
            source,
            state,
            writes: &mut *writes,
            slots: flights,
            pending: pending.bound(key),
            queue,
            work: turn.reborrow().app(),
        };
        if let Some(schedule) = scope.schedule.as_deref_mut() {
            schedule.progress(scope.source, driver.driver_ref().clock().now());
        }
        'items: {
            for chunk in &mut input {
                match A::receive(app.as_mut(), app_state, scope.reborrow(), chunk, driver.context()) {
                    Outcome::Continue => {}
                    done @ (Outcome::CloseAfter | Outcome::Failed(_)) => break 'items done,
                }
            }
            Outcome::Continue
        }
    };
    drop(input);
    drop(settle::<false, ID, A>(
        resident,
        recv,
        Ok(done),
        app,
        accept,
        deadlines,
        writes,
        flights,
        egress,
        runtime,
        pending,
        turn,
        driver,
    ));
}

pub(super) fn owned<'a, 'watch, 'w, 'd: 'w, ID: Identity + 'd, A>(
    mut resident: writer::Resident<'a, 'w, 'd, ID, A>,
    recv: writer::Receive<'a, 'w, 'd, ID, A>,
    input: wire::receive::Chunk<'w, 'd, A::Wire>,
    mut app: pin::Pin<&mut A>,
    accept: pin::Pin<&mut Accept<'watch, 'd, ID>>,
    deadlines: &mut deadline::Schedule<'d, ID>,
    writes: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
    flights: &flight::Slots<'d, ID>,
    egress: &mut egress::Storage<
        'd,
        ID,
        writer::Payload<A::Egress>,
        A::EgressTag,
        { crate::network::listener::IOV_CAP },
        writer::Reserve<A::EgressMode>,
    >,
    runtime: &mut <A::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
) where
    A: handler::Application<'w, 'd, ID>,
    A::Input: crate::network::connection::pool::recv::input::Mode<
            A::Wire,
            Kind = crate::network::connection::pool::recv::input::Retained,
        >,
{
    let key = recv.rearm.key();
    if resident.get().control.terminal.has_send() {
        pending.bound(key).wake();
    }
    let done = {
        let (_, queue) = egress.lanes.bind_mut(key);
        let types::Connection {
            control: source,
            state,
        } = &mut **resident.get_mut();
        let conn::State {
            conn: app_state,
            admission: _,
            control: state,
        } = state;
        let mut scope = conn::Ctx {
            schedule: source.has_owner().then_some(&mut *deadlines),
            source,
            state,
            writes: &mut *writes,
            slots: flights,
            pending: pending.bound(key),
            queue,
            work: turn.reborrow().app(),
        };
        if let Some(schedule) = scope.schedule.as_deref_mut() {
            schedule.progress(scope.source, driver.driver_ref().clock().now());
        }
        A::receive::<
            <<<A::Wire as wire::Spec>::Receive as wire::receive::Policy<A::Wire>>::Batch<'_>
                as wire::receive::raw::Batch<'_>>::Item,
        >(app.as_mut(), app_state, scope, input, driver.context())
    };
    drop(settle::<false, ID, A>(
        resident,
        recv,
        Ok(done),
        app,
        accept,
        deadlines,
        writes,
        flights,
        egress,
        runtime,
        pending,
        turn,
        driver,
    ));
}
