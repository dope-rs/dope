use std::{cell::Cell, task};

use crate::client::app::resume::{Mode, cleared};
use crate::{
    app::{
        creation,
        receive::{Failure, limits::Retention},
    },
    client::{
        Destination,
        close::{self, Request as _},
        conn,
        session::{
            self,
            codec::{self, staging},
            response::{Pending, Resume as _, work},
        },
    },
    network::{
        conn::{Rearm, pool::pending, setup::Native as _},
        wire::{
            self, domain,
            receive::{self, Chunk, mode},
        },
    },
};
use codec::{Codec as _, storage::Access as _};
use dope_core::driver::{
    self,
    route::{Identity, table::conn::Capacity},
    schedule::{
        app::{Permit, Work},
        clock,
    },
};
use o3::{
    base::marker::ThreadBound,
    buffer::{self, hold, storage::provided},
    mem::rc,
};

pub struct Retained;

type Guarded<'w, 'd, W, A> = hold::raw::Guarded<
    <<<W as wire::Spec>::Receive as receive::Policy<W>>::Cursor<'w, 'd> as receive::Source<
        'w,
        'd,
    >>::Billed<A>,
    <<<W as wire::Spec>::Receive as receive::Policy<W>>::Credit as mode::Credit>::Guard<'d>,
>;

const _: () = {
    use std::mem::size_of;

    use o3::buffer::resident::staging::Buf;

    type Item<'d> = Guarded<'d, 'd, wire::Identity, provided::raw::Paid<()>>;
    type Direct<'d> = hold::raw::Duplex<'d, hold::raw::Empty<'d, ()>, Item<'d>, codec::Exact>;
    type Buffered<'d> = hold::raw::Duplex<'d, Buf<'d, ()>, Item<'d>, codec::Exact>;
    assert!(size_of::<Direct<'_>>() == 4 * size_of::<usize>());
    assert!(size_of::<Buffered<'_>>() == 9 * size_of::<usize>());
    assert!(size_of::<buffer::View<'_, Direct<'_>>>() == 3 * size_of::<usize>());
    assert!(size_of::<buffer::View<'_, Buffered<'_>>>() == 3 * size_of::<usize>());
};

fn run<'w, 'd: 'w, const CHUNK: bool, ID: Identity + 'd, N, W, A: work::Admission>(
    (app, storage, conn): super::Active<'_, 'w, 'd, ID, N, W>,
    ((native, (_, control)), close, requests, rearm, pending, queued): super::Ingress<
        '_,
        '_,
        'w,
        'd,
        ID,
        W,
    >,
    work: &mut A,
    output: Destination<'_, 'd, N::Send, ID>,
    driver: &mut driver::Local<'d>,
) -> Result<(), Failure>
where
    W: wire::Spec + 'd,
    N: session::Parser<'w, 'd, W, ID>,
{
    let result = 'parse: {
        match conn.continuation.poll_resume() {
            task::Poll::Ready(None) => {}
            task::Poll::Ready(Some(pending)) if !CHUNK => {
                N::Pending::resume(
                    pending,
                    app,
                    &mut conn.conn_state,
                    output.id,
                    work,
                    close,
                    driver,
                );
                if !matches!(conn.continuation, Pending::Idle) {
                    break 'parse Ok(());
                }
            }
            task::Poll::Pending if !CHUNK => break 'parse Ok(()),
            task::Poll::Ready(Some(_)) | task::Poll::Pending => {
                break 'parse Err(Failure::Contract);
            }
        }
        let cause = loop {
            if !close.status().is_receiving() {
                break 'parse Ok(());
            }
            if N::DRIVER_ADMISSION {
                match conn.prepare(work, false) {
                    Ok(true) => {}
                    Ok(false) => break 'parse Ok(()),
                    Err(cause) => break cause,
                }
            }
            let again = match app.decode(conn, output, &storage.budget, work, close, driver) {
                Ok(again) => again,
                Err(cause) => break cause,
            };
            if !again || !matches!(conn.continuation, Pending::Idle) {
                break 'parse Ok(());
            }
        };
        conn.continuation = Pending::default();
        Err(cause)
    };
    if result.is_err() || matches!(conn.continuation, Pending::Idle) {
        conn.discard(app.codec());
        if !CHUNK {
            let closing = control.engine.lifecycle.is_closing();
            let ended = control.terminal.is_read_done();
            let next = control.engine.recv.resume_app(closing || ended);
            let wake =
                !closing && queued && (ended || next.is_some() && !control.engine.recv.is_paused())
                    || control.terminal.is_pending() && next.is_some();
            if next.is_some_and(Rearm::is_needed) && !queued {
                rearm.queue();
            }
            if wake {
                native.receiver().activate();
            }
        }
    }
    if result.is_err() || close.is_closing() {
        return result;
    }
    let Some(ready) = conn.continuation.status() else {
        return result;
    };
    if control.engine.recv.pause_app().is_exhausted() {
        rearm.remove();
    }
    if ready.is_ready() {
        requests.request_next();
        pending.wake();
    }
    result
}

fn poll_pending<P, ID: Identity>(
    state: &Pending<P>,
    target: pending::Handle<'_, '_, ID>,
) -> task::Poll<()> {
    let Some(ready) = state.status() else {
        return task::Poll::Ready(());
    };
    if ready.is_ready() {
        target.wake();
    }
    task::Poll::Pending
}

impl<'w, 'd: 'w, ID, N, W> Mode<'w, 'd, W, N, ID> for Retained
where
    ID: Identity + 'd,
    W: wire::Spec + 'd,
    N: session::Parser<'w, 'd, W, ID>,
{
    type Observation = N::Observation;
    type Input = (
        <N::Codec as codec::Codec>::Storage<
            hold::raw::Duplex<
                'd,
                <<N::Codec as codec::Codec>::Staging as staging::Seal>::Buf<'d, ID::Path>,
                Guarded<'w, 'd, W, Self::Bill>,
                codec::Exact,
            >,
        >,
        <N::Codec as codec::Codec>::State<'d, ID::Path>,
    );
    type Pending = Pending<N::Pending>;
    type Storage = staging::Storage<'d, N::Codec, ID::Path>;
    type Bill = provided::raw::Paid<ID::Path>;
    const RESUMABLE: bool = true;

    fn wake(conn: &mut session::Connection<'w, 'd, ID, N, W>) -> task::Poll<()> {
        conn.continuation.wake()
    }

    fn input(conn: &session::Connection<'w, 'd, ID, N, W>, queued: bool) -> session::Input {
        match conn.continuation.status() {
            None if queued => session::Input::Yield,
            None if conn.is_empty() => session::Input::Empty,
            None => session::Input::Partial,
            Some(task::Poll::Ready(())) => session::Input::Yield,
            Some(task::Poll::Pending) => session::Input::Blocked,
        }
    }

    fn initialize<'phase>(
        app: &N,
        storage: &Self::Storage,
        phase: &'phase mut Option<conn::Attached<'d, session::Connection<'w, 'd, ID, N, W>>>,
        now: clock::Moment<'d>,
    ) -> Result<&'phase mut conn::Attached<'d, session::Connection<'w, 'd, ID, N, W>>, rc::Error>
    {
        let stage: <<N::Codec as codec::Codec>::Staging as staging::Seal>::Buf<'d, ID::Path> =
            TryFrom::try_from(&storage.pool)?;
        let codec = app.codec();
        let source = hold::raw::Duplex::new(stage);
        Ok(phase.insert(conn::Attached {
            conn: session::Connection {
                input: codec.input(source, storage.budget),
                _bound: ThreadBound::NEW,
                conn_state: N::ConnState::default(),
                continuation: Pending::default(),
            },
            last_recv: now,
        }))
    }

    fn prepare(
        _: &N,
        storage: &Self::Storage,
        capacity: Capacity,
    ) -> Result<(domain::Retained, domain::Resident), creation::Error> {
        let retained = Retention::new(1, 0)
            .capacity(capacity)
            .map_err(creation::Error::Config)?;
        Ok((
            retained,
            buffer::raw::Policy::available(storage.budget.any()).into(),
        ))
    }

    fn receive<'turn, const FRESH: bool>(
        mut active: super::Active<'_, 'w, 'd, ID, N, W>,
        ingress: super::Ingress<'_, '_, 'w, 'd, ID, W>,
        chunk: Chunk<'w, 'd, W, Self::Bill>,
        receipt: <N::Observation as session::Observation<'d, N, N::ConnState, ID>>::Receipt,
        mut work: Work<'turn, 'd>,
        output: Destination<'_, 'd, N::Send, ID>,
        driver: &mut driver::Local<'d>,
    ) -> Result<(), Failure> {
        let (app, _, conn) = &mut active;
        let source = conn.input.0.edit().0;
        let chunk = chunk.into_source();
        let prefix = match &mut source.choice {
            hold::raw::Choice::Vacant(_) => {
                source.choice = hold::raw::Choice::Chunk {
                    chunk,
                    active: false,
                };
                false
            }
            hold::raw::Choice::Staged { proof, pending, .. } if pending.is_none() => {
                *pending = Some(chunk);
                !hold::raw::Stage::staged(&source.stage, proof).is_empty()
            }
            hold::raw::Choice::Staged { .. } | hold::raw::Choice::Chunk { .. } => {
                drop(chunk);
                drop(receipt);
                return Err(Failure::Contract);
            }
        };
        let (_, close, ..) = &ingress;
        app.received::<FRESH>(
            receipt,
            prefix,
            output.id,
            &mut conn.conn_state,
            close,
            driver.region_token(),
        );
        run::<true, ID, N, W, _>(active, ingress, &mut work, output, driver)
    }

    fn resume<'turn>(
        active: super::Active<'_, 'w, 'd, ID, N, W>,
        ingress: super::Ingress<'_, '_, 'w, 'd, ID, W>,
        work: Work<'turn, 'd>,
        permit: Permit<'turn, 'd>,
        output: Destination<'_, 'd, N::Send, ID>,
        driver: &mut driver::Local<'d>,
    ) -> Result<(), Failure> {
        let mut work = work::Reserve::new(work, permit);
        run::<false, ID, N, W, _>(active, ingress, &mut work, output, driver)
    }

    fn close<'turn>(
        (app, storage, conn): super::Active<'_, 'w, 'd, ID, N, W>,
        close: &mut conn::Packed,
        mut work: Work<'turn, 'd>,
        pending: pending::Handle<'_, 'd, ID>,
        output: Destination<'_, 'd, N::Send, ID>,
        request: close::Reason,
        driver: &mut driver::Local<'d>,
    ) -> task::Poll<()> {
        use conn::ClosePhase;

        let id = output.id;
        if matches!(close.phase, ClosePhase::Withdrawing | ClosePhase::Requested) {
            close.rule = close.rule.merge(close::Directive::reconnect(request));
            close.phase = ClosePhase::Quarantining;
        }
        let mut phase = close.phase;
        let mut reason = close.rule.reason();

        if !matches!(phase, ClosePhase::Settled) {
            conn.discard(app.codec());
            if matches!(phase, ClosePhase::Quarantining) {
                app.quarantine(id, &mut conn.conn_state, reason, driver.regions_mut());
                close.phase = ClosePhase::Retiring;
                phase = ClosePhase::Retiring;
                if matches!(conn.continuation, Pending::InputBlocked) {
                    conn.continuation = Pending::default();
                }
            }
            if let task::Poll::Ready(Some(pending)) = conn.continuation.poll_resume() {
                N::Pending::resume(
                    pending,
                    app,
                    &mut conn.conn_state,
                    id,
                    &mut work,
                    Cell::from_mut(close),
                    driver,
                );
            }
            if matches!(conn.continuation, Pending::InputBlocked)
                && (!matches!(phase, ClosePhase::Retiring)
                    || !matches!(reason, close::Reason::Remote))
            {
                conn.continuation = Pending::default();
            } else if poll_pending(&conn.continuation, pending).is_pending() {
                return task::Poll::Pending;
            }
            reason = close.rule.reason();
            if matches!(phase, ClosePhase::Retiring) {
                if matches!(reason, close::Reason::Remote) {
                    if N::DRIVER_ADMISSION && conn.admit(&mut work).is_pending() {
                        pending.wake();
                        return task::Poll::Pending;
                    }
                    match app.decode_eof(
                        conn,
                        output,
                        &storage.budget,
                        &mut work,
                        Cell::from_mut(close),
                        driver,
                    ) {
                        Ok(true) => {}
                        Ok(false) => {
                            if matches!(conn.continuation, Pending::Idle) {
                                conn.continuation = Pending::InputBlocked;
                            }
                            return poll_pending(&conn.continuation, pending);
                        }
                        Err(cause) => {
                            conn.continuation = Pending::default();
                            close.apply(close::Directive::reconnect(cause.into()));
                        }
                    }
                }
                close.phase = ClosePhase::Draining;
                if poll_pending(&conn.continuation, pending).is_pending() {
                    return task::Poll::Pending;
                }
            }
            reason = close.rule.reason();
            if cleared(
                app.clear_send(id, &conn.conn_state, reason, work, driver),
                pending,
            )
            .is_pending()
            {
                return task::Poll::Pending;
            }
            close.phase = ClosePhase::Settled;
        }
        reason = close.rule.reason();
        cleared(app.clear_recv(id, reason, work, driver), pending)
    }
}
