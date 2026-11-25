use std::{marker, ops::ControlFlow};

use dope_core::{
    driver::{
        self,
        route::{Identity, table::conn::Capacity},
        schedule,
        schedule::{app::Permit, clock},
    },
    io::socket,
};
use crate::network::connection::egress;
use crate::client::open as opening;
use crate::network::connection::pool::recv::input;
use crate::network::wire;
use crate::network::wire::{domain, open, terminal};
use crate::network::wire::receive::Chunk;
use drain::Mode as _;
use o3::{
    base::{cell::region, time::Positive},
    buffer::resident,
    mem::rc,
};

use crate::{
    app::{
        Park, creation,
        receive::{self, limits},
    },
    client::{
        app::{self, Resumed, defer::Controlled, request::Turn, resume},
        attempt, close, conn,
        session::{
            self,
            app::{drain, parser, request, retire},
            codec::{
                Codec,
                staging::{Policy as _, Seal},
            },
            ingress::{self, Source},
            policy::{Compatible, end, start},
            response::flow::Policy as _,
            turns,
        },
    },
};

type Staging<C> = <C as Codec>::Staging;

pub struct State<'w, 'd: 'w, ID: Identity, N: session::Session<'d, ID>, W: 'd> {
    pub(super) session: N,
    pub(super) budget: resident::Budget<'d>,
    pool: <Staging<N::Codec> as Seal>::Pool<'d>,
    wire: marker::PhantomData<(&'w (), *const W)>,
}

impl<'w, 'd: 'w, ID: Identity, N: session::Session<'d, ID>, W: wire::Spec + 'd>
    State<'w, 'd, ID, N, W>
{
    pub fn try_new<S>(
        setup: session::Setup<'d, N, S>,
        limit: Capacity,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Result<Self, creation::Error>
    where
        S: Source<'d>,
    {
        let (inner, limits) = setup.into_parts();
        let spec = Codec::staging(inner.codec());
        let plan = Staging::<N::Codec>::plan(spec).map_err(creation::Error::Ingress)?;
        let warm = Staging::<N::Codec>::warm(plan);
        let shared = warm.map_or(ingress::Buffers::EMPTY, |warm| limits.shared(warm));
        let reserve = limits.reserve();
        let layout = Staging::<N::Codec>::layout(plan, limit, shared, reserve)
            .map_err(creation::Error::Ingress)?;
        let budget = limits
            .acquire(reserve, driver)
            .map_err(creation::Error::Resident)?;
        let stage = match Staging::<N::Codec>::resident(layout) {
            Some(resident) => driver
                .storage
                .budget(resident)
                .map_err(creation::Error::Resident)?,
            None => budget,
        };
        let pool = Staging::<N::Codec>::pool(&stage, layout, limits.is_accounted())
            .map_err(creation::Error::IngressStorage)?;
        Ok(Self {
            session: inner,
            budget,
            pool,
            wire: marker::PhantomData,
        })
    }

    pub const fn session(&self) -> &N {
        &self.session
    }

    pub(crate) fn session_mut(&mut self) -> &mut N {
        &mut self.session
    }
}
impl<'w, 'd: 'w, ID: Identity, N, W> app::Application<'d, ID> for State<'w, 'd, ID, N, W>
where
    N: session::Parser<'d, ID>,
    W: input::Execution + 'd,
{
    type Conn = session::Connection<'w, 'd, ID, N, W>;
    type Connect = N::Connect;
    type Deferred = Controlled;
    type Failure = N::Failure;
    type Wire = W;
    type Send = N::Send;
    type Input = receive::Owned<N::Receipt>;
    type Requests = N::Requests;

    fn try_conn(&self) -> Result<Self::Conn, rc::Error> {
        session::Connection::try_new(&self.session, &self.pool, self.budget)
    }
}

impl<'w, 'd: 'w, ID: Identity, N, W> app::Receive<'d, ID> for State<'w, 'd, ID, N, W>
where
    N: session::Parser<'d, ID> + session::Retirement<'d, ID> + session::Scheduling<'d, ID>,
    W: input::Execution + 'd,
{
    type Continuation = resume::Retained;

    fn receipt(
        &self,
        id: conn::Id<'d, ID>,
        conn: &Self::Conn,
        region: &region::Token<region::Identity<'d>>,
    ) -> N::Receipt {
        self.session.receipt(id, &conn.conn_state, region)
    }

    fn withdraw(&mut self, id: conn::Id<'d, ID>, conn: &mut Self::Conn) -> app::Fence {
        self.session.withdraw(id, &mut conn.conn_state)
    }

    fn quiesce<'a>(
        &self,
        barrier: app::Barrier<'a, 'd, ID>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> app::Drain<'a, 'd, ID> {
        N::Drain::select(&self.session, barrier, driver.region_token())
    }

    fn eof< O>(
        &mut self,
        entry: conn::Ctx<'_, 'd, ID, Self::Wire, Self::Conn, O>,
        _: receive::End,
        egress: egress::Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> app::Eof {
        let (id, conn, close, ready) = entry.into_io();
        if !matches!(
            self.session.mode(id, &conn.conn_state),
            session::ReceiveMode::Duplex
        ) {
            return app::Eof::Close;
        }
        self.session.eof(&mut turns::Context::new(
            id,
            &mut conn.conn_state,
            egress,
            ready,
            driver.reborrow(),
            close,
        ))
    }

    fn fence<O>(
        &self,
        conn: conn::Ref<'_, 'd, ID, Self::Wire, Self::Conn, O>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> app::Fence {
        self.session
            .fence(conn.id(), &conn.state().conn_state, driver.region_token())
    }
}

impl<'w, 'd: 'w, ID: Identity, N, W> app::Resumable<'d, ID> for State<'w, 'd, ID, N, W>
where
    N: session::Parser<'d, ID> + session::Retirement<'d, ID> + session::Scheduling<'d, ID>,
    W: input::Execution + 'd,
{
    fn resident(&self) -> domain::Resident {
        self.budget.available().into()
    }

    fn wake(&mut self, conn: &mut Self::Conn) -> app::Wake {
        conn.continuation.wake()
    }

    fn inbound<O>(
        &self,
        conn: conn::Ref<'_, 'd, ID, Self::Wire, Self::Conn, O>,
        base: Positive,
        driver: &mut driver::Context<'_, 'd>,
    ) -> app::Inbound {
        self.session.inbound(
            conn.id(),
            &conn.state().conn_state,
            base,
            driver.region_token(),
        )
    }

    fn resume< 'turn, O>(
        &mut self,
        permit: Permit<'turn, 'd>,
        conn: conn::Ctx<'_, 'd, ID, Self::Wire, Self::Conn, O>,
        egress: egress::Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> <Self::Continuation as resume::Mode>::Outcome {
        let (id, conn, close, work, ready) = conn.into_parts();
        let session::Connection {
            ingress: input,
            conn_state: state,
            continuation: flow,
            ..
        } = conn;
        let mut ctx = turns::Context::new(id, state, egress, ready, driver.reborrow(), close);
        let parser = parser::Parser::new(&mut self.session, input, &self.budget, &mut ctx);
        let next = parser.run_admitted(flow, work, permit);
        next.finish(&mut ctx)
    }
}

impl<'w, 'd: 'w, ID: Identity, N, W> app::Owned<'w, 'd, ID, N::Receipt> for State<'w, 'd, ID, N, W>
where
    N: session::Parser<'d, ID> + session::Retirement<'d, ID> + session::Scheduling<'d, ID>,
    W: input::Execution + 'd,
{
    const RETENTION: limits::Retention = limits::Retention::new(1, 0);

    fn chunk< O>(
        &mut self,
        conn: conn::Ctx<'_, 'd, ID, Self::Wire, Self::Conn, O>,
        egress: egress::Queue<'_, 'd, Self::Send>,
        chunk: Chunk<'w, 'd, Self::Wire>,
        receipt: N::Receipt,
        driver: &mut driver::Context<'_, 'd>,
    ) -> <Self::Continuation as resume::Mode>::Outcome {
        let (id, conn, close, work, ready) = conn.into_parts();
        let session::Connection {
            ingress: input,
            conn_state: state,
            continuation: flow,
            ..
        } = conn;
        let has_prefix = !input.is_empty();
        if input.try_push(chunk).is_err() {
            return Resumed::Complete(app::ChunkOutcome::failed(receive::Failure::Contract));
        }
        let mut ctx = turns::Context::new(id, state, egress, ready, driver.reborrow(), close);
        self.session.received(receipt, has_prefix, &mut ctx);
        let next = parser::Parser::new(&mut self.session, input, &self.budget, &mut ctx)
            .run_retained(flow, work);
        next.finish(&mut ctx)
    }
}

impl<'w, 'd: 'w, ID: Identity, N, W> app::Lifecycle<'w, 'd, ID> for State<'w, 'd, ID, N, W>
where
    N: session::Parser<'d, ID>
        + session::Output<'d, ID>
        + session::Retirement<'d, ID>
        + session::Scheduling<'d, ID>
        + Compatible<'w, 'd, W, ID>,
    W: input::Execution + 'd,
{
    fn take_close(&self, conn: conn::Id<'d, ID>) -> Option<close::Directive> {
        self.session.take_close(conn)
    }

    fn wire_fail< O>(
        &mut self,
        conn: conn::Io<'_, 'd, ID, Self::Wire, Self::Conn, O>,
        _: egress::Queue<'_, 'd, Self::Send>,
        cause: terminal::Error<'w, Self::Wire>,
        driver: &mut driver::Context<'_, 'd>,
    ) {
        end::Sink::fail(
            self.session.terminal(),
            conn.id(),
            cause,
            driver.region_token(),
        );
    }

    fn io_fail< O>(
        &mut self,
        conn: conn::Io<'_, 'd, ID, Self::Wire, Self::Conn, O>,
        egress: egress::Queue<'_, 'd, Self::Send>,
        error: dope_core::Errno,
        driver: &mut driver::Context<'_, 'd>,
    ) {
        let (id, conn, close, ready) = conn.into_parts();
        let mut ctx = turns::Context::new(
            id,
            &mut conn.conn_state,
            egress,
            ready,
            driver.reborrow(),
            close,
        );
        session::Retirement::io_fail(&mut self.session, error, &mut ctx);
    }

    fn prepare< O>(
        &mut self,
        entry: conn::Ctx<'_, 'd, ID, Self::Wire, Self::Conn, O>,
        queued: bool,
        egress: egress::Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Context<'_, 'd>,
        wire: &W::Connection<'w, ID>,
    ) {
        let (id, conn, close, ready) = entry.into_io();
        let input = conn.input(queued);
        self.session.flush::<W>(
            &mut turns::Context::new(
                id,
                &mut conn.conn_state,
                egress,
                ready,
                driver.reborrow(),
                close,
            ),
            input,
            wire,
        );
    }

    fn sent(
        &mut self,
        conn: conn::Id<'d, ID>,
        pending: egress::Pending,
        token: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        self.session.sent(conn, pending, token);
    }

    fn settled(
        &mut self,
        conn: conn::Id<'d, ID>,
        payload: o3::mem::slot::Occupied<'_, Self::Send>,
        token: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        self.session.settled(conn, payload, token);
    }

    fn cancel(&mut self, payload: o3::mem::slot::Occupied<'_, Self::Send>, token: &mut region::Token<region::Identity<'d, 1>>) {
        self.session.cancel(payload, token);
    }

    fn close(
        &mut self,
        id: conn::Id<'d, ID>,
        conn: &mut Self::Conn,
        close: conn::Retire<'_, 'd, ID>,
        work: dope_core::driver::schedule::app::Work<'_, 'd>,
        ready: dope_core::driver::schedule::ready::Target<'d>,
        egress: egress::Queue<'_, 'd, Self::Send>,
        reason: close::Reason,
        driver: &mut driver::Context<'_, 'd>,
    ) -> app::CloseOutcome {
        retire::run(self, id, conn, close, work, ready, egress, reason, driver)
    }

    fn drained(
        &mut self,
        proof: conn::Retired<'d, ID, Self>,
        conn: &mut Self::Conn,
        driver: &mut driver::Context<'_, 'd>,
    ) {
        self.session.disconnect(turns::Retired::new(
            proof,
            &mut conn.conn_state,
            driver.reborrow(),
        ));
    }
}

impl<'w, 'd: 'w, ID: Identity, N, W> app::Opened<'w, 'd, ID> for State<'w, 'd, ID, N, W>
where
    N: session::Parser<'d, ID> + Compatible<'w, 'd, W, ID>,
    W: input::Execution + 'd,
{
    fn open(
        &mut self,
        key: attempt::Completion<'_, 'd, ID>,
        cause: open::Error<'w, W>,
        driver: &mut driver::Context<'_, 'd>,
    ) {
        start::Sink::fail(self.session.open(), key, cause, driver);
    }
}

impl<'w, 'd: 'w, ID: Identity, N, W> app::Connected<'d, ID> for State<'w, 'd, ID, N, W>
where
    N: session::Parser<'d, ID> + session::Connected<'d, ID>,
    W: input::Execution + 'd,
{
    type Activation = app::admit::Registered;

    fn connected< O>(
        &mut self,
        key: attempt::Completion<'_, 'd, ID>,
        peer: socket::Addr,
        entry: conn::Established<'_, 'd, ID, W, Self::Conn, O>,
        egress: egress::Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Context<'_, 'd>,
    ) {
        let (lifetime, conn, close, ready) = entry.into_io();
        let state = conn.activate(self.session.codec());
        self.session.connect(
            key,
            peer,
            turns::Startup {
                lifetime,
                state,
                sink: egress,
                ready,
                driver: driver.reborrow(),
                close,
            },
        );
    }
}

impl<'w, 'd: 'w, ID: Identity, N, W> app::Peer<'d, ID> for State<'w, 'd, ID, N, W>
where
    N: session::Parser<'d, ID> + session::Peer<'d, ID>,
    W: input::Execution + 'd,
{
    type Addr = N::Addr;

    fn connected< O>(
        &mut self,
        peer: Self::Addr,
        entry: conn::Ctx<'_, 'd, ID, W, Self::Conn, O>,
        egress: egress::Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Context<'_, 'd>,
    ) {
        let (id, conn, close, ready) = entry.into_io();
        let state = conn.activate(self.session.codec());
        self.session.connect(
            peer,
            &mut turns::Context::new(id, state, egress, ready, driver.reborrow(), close),
        );
    }
}

impl<'w, 'd: 'w, ID: Identity, N, W> app::Exhausted<'d, ID> for State<'w, 'd, ID, N, W>
where
    N: session::Parser<'d, ID> + session::Exhausted<'d, ID>,
    W: input::Execution + 'd,
{
    fn exhaust(
        &mut self,
        key: attempt::Completion<'_, 'd, ID>,
        cause: opening::Exhaustion,
        driver: &mut driver::Context<'_, 'd>,
    ) {
        self.session.exhaust(key, cause, driver);
    }
}

impl<'w, 'd: 'w, ID: Identity, N, W> app::Failed<'d, ID> for State<'w, 'd, ID, N, W>
where
    N: session::Parser<'d, ID> + session::Failed<'d, ID> + session::Exhausted<'d, ID>,
    W: input::Execution + 'd,
{
    fn failed(
        &mut self,
        key: attempt::Completion<'_, 'd, ID>,
        cause: attempt::ConnectFault,
        driver: &mut driver::Context<'_, 'd>,
    ) {
        self.session.failed(key, cause, driver);
    }
}

impl<'w, 'd: 'w, ID: Identity, N: request::Source<'d, ID>, W: input::Execution + 'd>
    app::Requests<'d, ID> for State<'w, 'd, ID, N, W>
{
    fn drain(&self, turn: &mut Turn<'_, 'd, Self::Conn, Self::Send, ID>) {
        <N as request::Source<'d, ID>>::drain(&self.session, turn);
    }
}

impl<'w, 'd: 'w, ID: Identity, N, W> app::Scheduling<'d, ID> for State<'w, 'd, ID, N, W>
where
    N: session::Parser<'d, ID> + session::Scheduling<'d, ID>,
    W: input::Execution + 'd,
{
    fn park(&mut self, park: &mut Park<'_, '_, 'd>) {
        self.session.park(park);
    }

    fn shutdown(&mut self) {
        self.session.shutdown();
    }

    fn progress(
        &self,
        region: &region::Token<region::Identity<'d>>,
        clock: clock::Clock<'_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        self.session.progress(region, clock, state)
    }
}
