use crate::client::close::Request as _;

use dope_core::driver::{
    self,
    route::{Identity, table::conn::Capacity},
    schedule,
};
use o3::{
    buffer::{self, hold, resident},
    mem::rc,
};

use crate::{
    app::{
        creation,
        receive::{self, Failure},
    },
    client::{
        self,
        app::{
            self,
            resume::{Complete, Mode, Retained},
        },
        conn,
        session::{
            self,
            codec::{
                self,
                mode::raw::Received,
                staging::{self, Buffer},
            },
            response::{self, flow::Pending, work},
        },
    },
    network::{
        connection::{
            duplex, egress,
            pool::{pending, recv},
            slot::types,
        },
        wire::{self, domain},
    },
};
use codec::Codec as _;

type Stage<'d, C> = <<C as codec::Codec>::Staging as staging::Seal>::Buf<'d>;
pub(in crate::client::session) type Storage<'d, C, R> =
    <C as codec::Codec>::Storage<codec::mode::raw::Source<'d, Stage<'d, C>, R>>;

impl<'w, 'd: 'w, ID, N, W> session::Connection<'w, 'd, ID, N, W>
where
    ID: Identity + 'd,
    W: wire::Spec + 'd,
    N: session::Parser<'w, 'd, W, ID>,
{
    pub fn parts(
        &mut self,
    ) -> (
        &mut <N::Codec as codec::Codec>::Storage<impl hold::raw::Retain<'d> + buffer::raw::Consume>,
        &mut <N::Codec as codec::Codec>::State<'d>,
        &mut N::ConnState,
        &mut Pending<N::Pending>,
    ) {
        (
            &mut self.input.0,
            &mut self.input.1,
            &mut self.conn_state,
            &mut self.continuation,
        )
    }

    pub fn limit(&self) -> staging::Limit {
        N::Codec::source(&self.input.0).stage.limit()
    }

    pub fn direct(&mut self) -> &mut Pending<N::Pending> {
        N::Codec::edit(&mut self.input.0).0.direct();
        &mut self.continuation
    }

    pub fn restart(&mut self, codec: &N::Codec) -> &mut Pending<N::Pending> {
        let (storage, state) = &mut self.input;
        codec.restart(storage, state).0.direct();
        &mut self.continuation
    }

    pub(in crate::client) fn is_empty(&self) -> bool {
        let source = N::Codec::source(&self.input.0);
        source.as_ref().is_empty()
            && !matches!(
                &source.received,
                Received::Staged { pending: Some(chunk), .. }
                    if !chunk.as_ref().is_empty()
            )
    }

    pub(in crate::client) fn discard(&mut self, codec: &N::Codec) {
        let (storage, state) = &mut self.input;
        let source = if matches!(
            N::Codec::source(storage).received,
            Received::Chunk { active: true, .. }
        ) {
            codec.restart(storage, state)
        } else {
            N::Codec::edit(storage)
        };
        match &mut source.0.received {
            Received::Staged { pending, .. } => *pending = None,
            Received::Vacant(_) => {}
            received => *received = Received::Vacant(&[]),
        }
    }

    pub fn clear(&mut self, codec: &N::Codec) -> &mut Pending<N::Pending> {
        let (storage, state) = &mut self.input;
        let source = codec.restart(storage, state).0;
        source.received = Received::Vacant(&[]);
        if let Some(stage) = source.stage.buffered() {
            stage.clear();
        }
        &mut self.continuation
    }

    pub fn next<A: session::response::work::Admission>(
        &mut self,
        work: &mut A,
        duplex: bool,
    ) -> Result<bool, Failure> {
        let source = N::Codec::edit(&mut self.input.0).0;
        if duplex && let Received::Staged { target, .. } = &mut source.received {
            *target = None;
        }
        if !source.prepare()? {
            return Ok(false);
        }
        Ok(self.admit(work))
    }

    pub fn admit<A: session::response::work::Admission>(&mut self, work: &mut A) -> bool {
        if work.admit() {
            true
        } else {
            self.continuation = Pending::InputReady;
            false
        }
    }

    pub fn preserve(&mut self) -> Result<(), Failure> {
        N::Codec::edit(&mut self.input.0).0.preserve(None)?;
        Ok(())
    }

    pub fn wait(&mut self, target: Option<usize>) -> Result<bool, Failure> {
        let source = N::Codec::edit(&mut self.input.0).0;
        let left = source.as_ref().len();
        let target = match target {
            Some(target) => {
                let staging::Bound::Buffered(limit) = source.stage.limit().0 else {
                    return Err(Failure::ParseCapacity);
                };
                if target <= left || target > limit.get() as usize {
                    return Err(Failure::ParseCapacity);
                }
                Some(codec::Exact::from_valid(target))
            }
            None => {
                match source.stage.limit().0 {
                    staging::Bound::Buffered(limit) if left >= limit.get() as usize => {
                        return Err(Failure::ParseCapacity);
                    }
                    staging::Bound::Direct if left != 0 => {
                        return Err(Failure::ParseCapacity);
                    }
                    staging::Bound::Buffered(_) | staging::Bound::Direct => {}
                }
                None
            }
        };
        source.preserve(target)
    }

    pub fn wait_eof(&mut self) -> Result<bool, Failure> {
        let source = N::Codec::edit(&mut self.input.0).0;
        if let staging::Bound::Buffered(retained) = source.stage.limit().0
            && source.as_ref().len() == retained.get() as usize
        {
            return match source.preserve(Some(codec::Exact::from_valid(retained.get() as usize))) {
                Ok(false) => Ok(false),
                Ok(true) => Err(Failure::ParseCapacity),
                Err(error) => Err(error),
            };
        }
        self.wait(None)
    }
}

fn run<'w, 'd: 'w, const CHUNK: bool, ID: Identity + 'd, N, W, A: work::Admission>(
    app: &mut N,
    budget: &resident::Budget<'d>,
    conn: &mut session::Connection<'w, 'd, ID, N, W>,
    control: &mut types::Control<'w, 'd, ID, W>,
    close: &mut conn::Closing,
    requests: &mut conn::state::Work,
    rearm: &mut recv::Rearm<'_, 'd, ID>,
    pending: pending::Handle<'_, 'd, ID>,
    queued: bool,
    work: &mut A,
    id: conn::Id<'d, ID>,
    ready: schedule::ready::Target<'d>,
    sink: egress::Queue<'_, 'd, N::Send>,
    driver: &mut driver::Local<'d>,
) -> Result<(), Failure>
where
    W: wire::Spec + 'd,
    N: session::Parser<'w, 'd, W, ID>,
{
    let result = 'parse: {
        match &conn.continuation {
            Pending::Idle(_) => {}
            Pending::InputReady => conn.continuation = Pending::default(),
            Pending::Ready(_) if !CHUNK => {
                app.resume(conn, id, work, close, ready, sink, driver);
                if !matches!(conn.continuation, Pending::Idle(_)) {
                    break 'parse Ok(());
                }
            }
            Pending::InputBlocked | Pending::Blocked(_) if !CHUNK => {
                break 'parse Ok(());
            }
            Pending::Ready(_) | Pending::InputBlocked | Pending::Blocked(_) => {
                break 'parse Err(Failure::Contract);
            }
        }
        loop {
            if !close.status().is_receiving() {
                break 'parse Ok(());
            }
            let again = match app.decode(conn, id, budget, work, close, ready, sink, driver) {
                Ok(again) => again,
                Err(cause) => {
                    conn.continuation = Pending::default();
                    break 'parse Err(cause);
                }
            };
            match &conn.continuation {
                Pending::Idle(_) if again => {}
                Pending::Idle(_)
                | Pending::InputReady
                | Pending::InputBlocked
                | Pending::Ready(_)
                | Pending::Blocked(_) => break 'parse Ok(()),
            }
        }
    };
    if result.is_err() || matches!(conn.continuation, Pending::Idle(_)) {
        conn.discard(app.codec());
    }
    if !CHUNK && (result.is_err() || matches!(conn.continuation, Pending::Idle(_))) {
        let closing = control.engine.operations.lifecycle.is_closing();
        let ended = control.terminal.is_read_done();
        let next = control.engine.operations.recv.resume_app(closing || ended);
        let wake = !closing
            && (queued && (ended || next.is_some() && !control.engine.operations.recv.is_paused())
                || control.terminal.is_pending() && next.is_some());
        if next.is_some_and(duplex::Rearm::is_needed) && !queued {
            rearm.queue();
        }
        if wake {
            control.io().ready_handle().activate();
        }
    }
    if result.is_err() || close.is_closing() {
        return result;
    }
    match &conn.continuation {
        Pending::InputReady | Pending::Ready(_) => {
            if control.engine.operations.recv.pause_app().is_exhausted() {
                rearm.remove();
            }
            requests.request_next();
            pending.wake();
        }
        Pending::InputBlocked | Pending::Blocked(_) => {
            if control.engine.operations.recv.pause_app().is_exhausted() {
                rearm.remove();
            }
        }
        Pending::Idle(_) => {}
    }
    result
}

impl<'w, 'd: 'w, ID, N, W> Mode<'w, 'd, W, N, ID> for Retained
where
    ID: Identity + 'd,
    W: wire::Spec + 'd,
    N: session::Parser<'w, 'd, W, ID>,
{
    type Input = (
        Storage<'d, N::Codec, wire::receive::Chunk<'w, 'd, W>>,
        <N::Codec as codec::Codec>::State<'d>,
    );
    type Pending = Pending<N::Pending>;
    type Storage = staging::Storage<'d, N::Codec>;
    const RESUMABLE: bool = true;

    fn wake(conn: &mut session::Connection<'w, 'd, ID, N, W>) -> bool {
        conn.continuation.wake()
    }

    fn input(conn: &session::Connection<'w, 'd, ID, N, W>, queued: bool) -> session::Input {
        match &conn.continuation {
            Pending::Idle(_) if queued => session::Input::Yield,
            Pending::Idle(_) if conn.is_empty() => session::Input::Empty,
            Pending::Idle(_) => session::Input::Partial,
            Pending::InputReady | Pending::Ready(_) => session::Input::Yield,
            Pending::InputBlocked | Pending::Blocked(_) => session::Input::Blocked,
        }
    }

    fn initialize<'phase>(
        app: &N,
        storage: &Self::Storage,
        phase: &'phase mut Option<conn::state::Attached<'d, session::Connection<'w, 'd, ID, N, W>>>,
        now: schedule::clock::Moment<'d>,
    ) -> Result<
        &'phase mut conn::state::Attached<'d, session::Connection<'w, 'd, ID, N, W>>,
        rc::Error,
    > {
        let stage =
            <<N::Codec as codec::Codec>::Staging as staging::Seal>::Buf::try_from(&storage.pool)?;
        let codec = app.codec();
        let state = codec.state(storage.budget);
        let source = codec::mode::raw::Source::new(stage);
        let input = codec.storage(source, &state);
        Ok(phase.insert(conn::state::Attached {
            conn: session::Connection {
                input: (input, state),
                _bound: o3::base::marker::ThreadBound::NEW,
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
        let retained = receive::limits::Retention::new(1, 0)
            .capacity(capacity)
            .map_err(creation::Error::Config)?;
        Ok((retained, o3::buffer::raw::Policy::available(storage.budget).into()))
    }

    fn receive<'turn>(
        app: &mut N,
        storage: &codec::staging::Storage<'d, N::Codec>,
        conn: &mut session::Connection<'w, 'd, ID, N, W>,
        control: &mut types::Control<'w, 'd, ID, W>,
        close: &mut conn::Closing,
        requests: &mut conn::state::Work,
        rearm: &mut recv::Rearm<'_, 'd, ID>,
        pending: pending::Handle<'_, 'd, ID>,
        queued: bool,
        chunk: wire::receive::Chunk<'w, 'd, W>,
        receipt: N::Receipt,
        mut work: schedule::app::Work<'turn, 'd>,
        id: conn::Id<'d, ID>,
        ready: schedule::ready::Target<'d>,
        sink: egress::Queue<'_, 'd, N::Send>,
        driver: &mut driver::Local<'d>,
    ) -> Result<(), Failure> {
        let has_prefix = !conn.is_empty();
        let received = &mut N::Codec::edit(&mut conn.input.0).0.received;
        match received {
            codec::mode::raw::Received::Vacant(_) => {
                *received = codec::mode::raw::Received::Chunk {
                    chunk,
                    active: false,
                };
            }
            codec::mode::raw::Received::Staged { pending, .. } if pending.is_none() => {
                *pending = Some(chunk);
            }
            codec::mode::raw::Received::Staged { .. }
            | codec::mode::raw::Received::Chunk { .. } => {
                drop(chunk);
                drop(receipt);
                return Err(Failure::Contract);
            }
        }
        app.received(
            receipt,
            has_prefix,
            id,
            &mut conn.conn_state,
            close,
            ready,
            sink,
            driver,
        );
        run::<true, ID, N, W, _>(
            app,
            &storage.budget,
            conn,
            control,
            close,
            requests,
            rearm,
            pending,
            queued,
            &mut work,
            id,
            ready,
            sink,
            driver,
        )
    }

    fn resume<'turn>(
        app: &mut N,
        storage: &codec::staging::Storage<'d, N::Codec>,
        conn: &mut session::Connection<'w, 'd, ID, N, W>,
        control: &mut types::Control<'w, 'd, ID, W>,
        close: &mut conn::Closing,
        requests: &mut conn::state::Work,
        rearm: &mut recv::Rearm<'_, 'd, ID>,
        pending: pending::Handle<'_, 'd, ID>,
        queued: bool,
        work: schedule::app::Work<'turn, 'd>,
        permit: schedule::app::Permit<'turn, 'd>,
        id: conn::Id<'d, ID>,
        ready: schedule::ready::Target<'d>,
        sink: egress::Queue<'_, 'd, N::Send>,
        driver: &mut driver::Local<'d>,
    ) -> Result<(), Failure> {
        let mut work = response::work::Reserve::new(work, permit);
        run::<false, ID, N, W, _>(
            app,
            &storage.budget,
            conn,
            control,
            close,
            requests,
            rearm,
            pending,
            queued,
            &mut work,
            id,
            ready,
            sink,
            driver,
        )
    }

    fn close<'turn>(
        app: &mut N,
        storage: &codec::staging::Storage<'d, N::Codec>,
        conn: &mut session::Connection<'w, 'd, ID, N, W>,
        close: &mut conn::closing::Packed,
        mut work: schedule::app::Work<'turn, 'd>,
        pending: pending::Handle<'_, 'd, ID>,
        id: conn::Id<'d, ID>,
        ready: schedule::ready::Target<'d>,
        sink: egress::Queue<'_, 'd, N::Send>,
        requested: client::close::Reason,
        driver: &mut driver::Local<'d>,
    ) -> bool {
        use conn::ClosePhase;
        use response::flow::Pending;

        if matches!(close.phase, ClosePhase::Withdrawing | ClosePhase::Requested) {
            close.rule = close
                .rule
                .merge(client::close::Directive::reconnect(requested));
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
            match &conn.continuation {
                Pending::Ready(_) => {
                    app.resume(
                        conn,
                        id,
                        &mut work,
                        std::cell::Cell::from_mut(close),
                        ready,
                        sink,
                        driver,
                    );
                }
                Pending::InputReady => conn.continuation = Pending::default(),
                Pending::InputBlocked
                    if !matches!(phase, ClosePhase::Retiring)
                        || !matches!(reason, client::close::Reason::Remote) =>
                {
                    conn.continuation = Pending::default();
                }
                Pending::Idle(_) | Pending::InputBlocked | Pending::Blocked(_) => {}
            }
            match &conn.continuation {
                Pending::InputReady | Pending::Ready(_) => {
                    pending.wake();
                    return false;
                }
                Pending::InputBlocked | Pending::Blocked(_) => return false,
                Pending::Idle(_) => {}
            }
            reason = close.rule.reason();
            if matches!(phase, ClosePhase::Retiring) {
                if matches!(reason, client::close::Reason::Remote) {
                    match app.decode_eof(
                        conn,
                        id,
                        &storage.budget,
                        &mut work,
                        std::cell::Cell::from_mut(close),
                        ready,
                        sink,
                        driver,
                    ) {
                        Ok(true) => {}
                        Ok(false) => {
                            if matches!(conn.continuation, Pending::Idle(_)) {
                                conn.continuation = Pending::InputBlocked;
                            }
                            if matches!(conn.continuation, Pending::InputReady | Pending::Ready(_))
                            {
                                pending.wake();
                            }
                            return false;
                        }
                        Err(cause) => {
                            conn.continuation = Pending::default();
                            close.apply(client::close::Directive::reconnect(cause.into()));
                        }
                    }
                }
                close.phase = ClosePhase::Draining;
            }
            match &conn.continuation {
                Pending::InputReady | Pending::Ready(_) => {
                    pending.wake();
                    return false;
                }
                Pending::InputBlocked | Pending::Blocked(_) => return false,
                Pending::Idle(_) => {}
            }
            reason = close.rule.reason();
            match app.clear_send(id, &conn.conn_state, reason, work, driver) {
                egress::Cleared::Done => {}
                egress::Cleared::Retry => {
                    pending.wake();
                    return false;
                }
                egress::Cleared::Waiting => return false,
            }
            close.phase = ClosePhase::Settled;
        }
        reason = close.rule.reason();
        match app.clear_recv(id, reason, work, driver) {
            egress::Cleared::Done => true,
            egress::Cleared::Retry => {
                pending.wake();
                false
            }
            egress::Cleared::Waiting => false,
        }
    }
}

impl<'w, 'd: 'w, ID, N, W> Mode<'w, 'd, W, N, ID> for Complete
where
    ID: Identity + 'd,
    W: wire::Spec + 'd,
    N: app::Owned<'w, 'd, W, ID>,
{
    type Input = ();
    type Pending = ();
    type Storage = ();
    const RESUMABLE: bool = false;

    fn wake(_: &mut session::Connection<'w, 'd, ID, N, W>) -> bool {
        false
    }

    fn input(_: &session::Connection<'w, 'd, ID, N, W>, _: bool) -> session::Input {
        session::Input::Empty
    }

    fn initialize<'phase>(
        _: &N,
        _: &Self::Storage,
        phase: &'phase mut Option<conn::state::Attached<'d, session::Connection<'w, 'd, ID, N, W>>>,
        now: schedule::clock::Moment<'d>,
    ) -> Result<
        &'phase mut conn::state::Attached<'d, session::Connection<'w, 'd, ID, N, W>>,
        rc::Error,
    > {
        Ok(phase.insert(conn::state::Attached {
            conn: session::Connection {
                input: (),
                _bound: o3::base::marker::ThreadBound::NEW,
                conn_state: N::ConnState::default(),
                continuation: (),
            },
            last_recv: now,
        }))
    }

    fn prepare(
        app: &N,
        _: &Self::Storage,
        capacity: Capacity,
    ) -> Result<(domain::Retained, domain::Resident), creation::Error> {
        let retained = app
            .retention()
            .capacity(capacity)
            .map_err(creation::Error::Config)?;
        Ok((retained, domain::Resident::ZERO))
    }

    fn receive<'turn>(
        app: &mut N,
        _: &(),
        _: &mut session::Connection<'w, 'd, ID, N, W>,
        _: &mut types::Control<'w, 'd, ID, W>,
        _: &mut conn::Closing,
        _: &mut conn::state::Work,
        _: &mut recv::Rearm<'_, 'd, ID>,
        _: pending::Handle<'_, 'd, ID>,
        _: bool,
        chunk: wire::receive::Chunk<'w, 'd, W>,
        receipt: N::Receipt,
        _: schedule::app::Work<'turn, 'd>,
        id: conn::Id<'d, ID>,
        _: schedule::ready::Target<'d>,
        _: egress::Queue<'_, 'd, N::Send>,
        driver: &mut driver::Local<'d>,
    ) -> Result<(), Failure> {
        app.chunk(id, chunk, receipt, driver.region_token())
    }

    fn resume<'turn>(
        _: &mut N,
        _: &(),
        _: &mut session::Connection<'w, 'd, ID, N, W>,
        _: &mut types::Control<'w, 'd, ID, W>,
        _: &mut conn::Closing,
        _: &mut conn::state::Work,
        _: &mut recv::Rearm<'_, 'd, ID>,
        _: pending::Handle<'_, 'd, ID>,
        _: bool,
        _: schedule::app::Work<'turn, 'd>,
        _: schedule::app::Permit<'turn, 'd>,
        _: conn::Id<'d, ID>,
        _: schedule::ready::Target<'d>,
        _: egress::Queue<'_, 'd, N::Send>,
        _: &mut driver::Local<'d>,
    ) -> Result<(), Failure> {
        Ok(())
    }

    fn close<'turn>(
        app: &mut N,
        _: &(),
        _: &mut session::Connection<'w, 'd, ID, N, W>,
        _: &mut conn::closing::Packed,
        work: schedule::app::Work<'turn, 'd>,
        pending: pending::Handle<'_, 'd, ID>,
        id: conn::Id<'d, ID>,
        _: schedule::ready::Target<'d>,
        _: egress::Queue<'_, 'd, N::Send>,
        requested: client::close::Reason,
        driver: &mut driver::Local<'d>,
    ) -> bool {
        match app.clear_recv(id, requested, work, driver) {
            egress::Cleared::Done => true,
            egress::Cleared::Retry => {
                pending.wake();
                false
            }
            egress::Cleared::Waiting => false,
        }
    }
}
