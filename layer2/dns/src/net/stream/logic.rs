use dope::manifold::app::{Maintain, Park};
use dope::manifold::client::app::SendEvents;
use dope::manifold::network::conn::egress::metadata::Queue;
use std::{cell, convert::Infallible};

use dope::core::driver::route::Identity;
use dope::core::driver::schedule::{app::Work, ready};
use dope::core::{Errno, driver, io::transfer};
use dope::manifold::app::receive;
use dope::manifold::client::app::{connect, failure, request, resume};
use dope::manifold::client::close::Request as _;
use dope::manifold::client::session::{
    self,
    response::{self, work},
};
use dope::manifold::client::{
    app, attempt, close,
    conn::{self, open},
};
use dope::manifold::network::{conn::egress, wire};
use o3::{
    base::{cell::region, time::Positive},
    buffer::{self, resident},
    mem::slot,
};
use stream::cursor::Cursor;

use crate::{
    lookup::error,
    net::{
        entropy, stream,
        stream::{
            codec,
            link::{Bind, Link, Retiring},
        },
    },
    storage::{
        self,
        queries::{
            self, index,
            stream::{Frame, Submission},
        },
    },
};

pub(crate) struct Logic<'life, 's, 'd: 'life, ID: Identity, const LANES: usize, const N: usize> {
    pub(crate) root: &'life storage::State<'s, 'd, LANES, N>,
    codec: codec::Prefix,
    random: entropy::Stream<'d>,
    link: cell::Cell<Option<Link<'life, 's, 'd, ID, LANES, N>>>,
}

impl<'life, 's, 'd: 'life, ID: Identity, const LANES: usize, const N: usize>
    Logic<'life, 's, 'd, ID, LANES, N>
{
    pub(crate) const fn new(
        root: &'life storage::State<'s, 'd, LANES, N>,
        random: entropy::Stream<'d>,
    ) -> Self {
        Self {
            root,
            codec: codec::Prefix,
            random,
            link: cell::Cell::new(None),
        }
    }

    fn bind(&self, token: conn::Id<'d, ID>) -> Option<Bind<'life, 's, 'd, ID, LANES, N>> {
        let Some(Link::Open(bind)) = self.link.get() else {
            return None;
        };
        (bind.token == token).then_some(bind)
    }

    fn retire(&self, bind: Bind<'life, 's, 'd, ID, LANES, N>, error: Option<error::Kind>) {
        self.link.set(Some(Link::Retiring(Retiring {
            token: bind.token,
            peer: bind.peer,
            branches: index::Retirement::new(),
            error,
        })));
    }

    fn reject(close: &impl close::Request) {
        close.request(close::Directive::reconnect(close::Reason::Protocol));
    }

    fn fail(&self, cause: codec::Error, id: conn::Id<'d, ID>, close: &impl close::Request) {
        if let Some(bind) = self.bind(id) {
            self.retire(bind, Some(error::Kind::Stream(cause)));
        }
        Self::reject(close);
    }

    fn close(
        bind: Bind<'life, 's, 'd, ID, LANES, N>,
        status: queries::StreamStatus,
    ) -> Option<close::Reason> {
        if status.live && !status.live_for_server {
            return Some(close::Reason::EndpointRetired);
        }
        if bind.ids.next().is_none() && status.pending_for_server && !status.transactions {
            return Some(close::Reason::Local(close::LocalOrigin::ScheduledRotation));
        }
        None
    }
}

impl<'life, 's, 'd: 'life, ID: Identity, const LANES: usize, const N: usize>
    session::Observation<'d, Self, (), ID> for Logic<'life, 's, 'd, ID, LANES, N>
{
    type Receipt = ();

    fn inbound(
        app: &Self,
        _: conn::Id<'d, ID>,
        _: &(),
        _: Positive,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> app::Inbound {
        app::Inbound::Awaiting(app.root.queries.config.query.attempt_timeout)
    }
}

impl<'w, 'life, 's, 'd: 'life + 'w, ID: Identity + 'd, const LANES: usize, const N: usize, W>
    session::Parser<'w, 'd, W, ID> for Logic<'life, 's, 'd, ID, LANES, N>
where
    W: wire::Spec + 'd,
{
    fn quarantine(
        &self,
        conn: conn::Id<'d, ID>,
        _: &mut Self::ConnState,
        reason: close::Reason,
        token: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        let Some(link) = self.link.get().filter(|link| link.token() == conn) else {
            return;
        };
        let cause = error::Kind::Close { reason };
        if cause.is_terminal() {
            self.root.queries.exhaust_tcp(&mut token.1, cause);
        }
        if let Link::Open(bind) = link {
            self.retire(bind, None);
        }
    }

    type Observation = Self;
    type Codec = codec::Prefix;
    type Pending = Infallible;

    fn codec(&self) -> &Self::Codec {
        &self.codec
    }

    fn decode<A: work::Admission>(
        &mut self,
        conn: &mut session::Connection<'w, 'd, ID, Self, W>,
        (id, _, _): (
            conn::Id<'d, ID>,
            ready::Target<'d>,
            Queue<'_, 'd, Self::Send>,
        ),
        _: &resident::Budget<'d>,
        work: &mut A,
        close: &conn::Closing,
        driver: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if !conn.next(work, false)? {
            return Ok(false);
        }
        {
            let (storage, _, _, _) = conn.parts();
            let count = codec::Prefix::required(storage.as_ref());
            if storage.as_ref().len() < count.get() {
                conn.direct();
                return conn.wait(Some(count.get()));
            }
            match buffer::raw::Input::from(storage)
                .try_prefix::<{ transfer::MAX_BYTES as u32 }>(size_of::<u16>(), count)
            {
                Ok(selected) => {
                    'packet: {
                        let Some(bind) = self.bind(id) else {
                            Self::reject(close);
                            break 'packet;
                        };
                        let now = driver.driver_ref().clock().now();
                        let frame = selected.view();
                        let status =
                            match bind
                                .peer
                                .try_recv(driver.state_token(), frame.as_slice(), now)
                            {
                                Ok(status) => status,
                                Err(cause) => {
                                    self.retire(
                                        bind,
                                        Some(error::Kind::Malformed(error::Malformed::Packet(
                                            cause,
                                        ))),
                                    );
                                    Self::reject(close);
                                    break 'packet;
                                }
                            };
                        if let Some(reason) = Self::close(bind, status) {
                            close.request(close::Directive::reconnect(reason));
                        }
                    }
                    selected.commit();
                }
                Err(error) => self.fail(codec::Error::Input(error), id, close),
            }
        }
        *conn.direct() = response::raw::Pending::default();
        Ok(true)
    }

    fn decode_eof<A: work::Admission>(
        &mut self,
        conn: &mut session::Connection<'w, 'd, ID, Self, W>,
        (id, _, _): (
            conn::Id<'d, ID>,
            ready::Target<'d>,
            Queue<'_, 'd, Self::Send>,
        ),
        _: &resident::Budget<'d>,
        work: &mut A,
        close: &impl close::Request,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if conn.admit(work).is_pending() {
            return Ok(false);
        }
        let (storage, _, _, _) = conn.parts();
        if let Err(error) = codec::Prefix::finish(storage.as_ref()) {
            self.fail(error, id, close);
        }
        *conn.clear(&self.codec) = response::raw::Pending::default();
        Ok(true)
    }
}

impl<'life, 's, 'd: 'life, ID: Identity + 'd, const LANES: usize, const N: usize>
    SendEvents<'d, Frame, ID> for &mut Logic<'life, 's, 'd, ID, LANES, N>
{
    fn sent(
        self,
        conn: conn::Id<'d, ID>,
        pending: egress::Pending,
        token: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        if pending == egress::Pending::Absent
            && let Some(bind) = self.bind(conn)
            && bind.peer.status(token).pending_for_server
        {
            bind.wake.wake();
        }
    }

    fn cancel(
        self,
        payload: slot::Occupied<'_, Frame>,
        token: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        let id = payload.cancel();
        drop(payload);
        self.root.queries.undo_stream(token, id);
    }
}

impl<'d, ID: Identity, const LANES: usize, const N: usize> Maintain<'d>
    for &Logic<'_, '_, 'd, ID, LANES, N>
{
    fn park(self, Park { work, regions }: Park<'_, '_, 'd>) {
        let Some(Link::Open(bind)) = self.link.get() else {
            return;
        };
        let status = bind.peer.status(&mut regions.1);
        let pending = status.pending_for_server && !bind.blocked && bind.ids.next().is_some();
        if (pending || Logic::close(bind, status).is_some()) && work.permit().is_some() {
            bind.wake.wake();
        }
    }
}

impl<ID: Identity, const LANES: usize, const N: usize> app::Stop
    for &Logic<'_, '_, '_, ID, LANES, N>
{
    fn stop(self) {
        if let Some(Link::Open(bind)) = self.link.get() {
            bind.wake.wake();
        }
    }
}

impl<'d, ID: Identity + 'd, const LANES: usize, const N: usize> app::Prepare<'d, (), Frame, ID>
    for &Logic<'_, '_, 'd, ID, LANES, N>
{
    fn prepare(self, out: app::Output<'_, 'd, (), Frame, ID>) {
        if let Some(bind) = self.bind(out.id)
            && let Some(reason) =
                Logic::<ID, LANES, N>::close(bind, bind.peer.status(out.driver.state_token()))
        {
            out.close.request(close::Directive::reconnect(reason));
        }
    }
}

impl<'w, 'life, 's, 'd: 'life + 'w, ID: Identity + 'd, const LANES: usize, const N: usize, W>
    app::Application<'w, 'd, W, ID> for Logic<'life, 's, 'd, ID, LANES, N>
where
    W: wire::Spec + 'd,
{
    type ConnState = ();
    type Continuation = resume::Retained;
    type Connect = connect::Peer;
    type Failure = failure::Controlled;
    type Send = Frame;
    type Requests = request::Enabled;

    fn send_events(&mut self) -> Option<impl SendEvents<'d, Self::Send, ID>> {
        Some(self)
    }

    fn output(&mut self) -> Option<impl app::Prepare<'d, Self::ConnState, Self::Send, ID>> {
        Some(&*self)
    }

    fn io_fail(
        &mut self,
        error: Errno,
        id: conn::Id<'d, ID>,
        _: &mut Self::ConnState,
        _: &impl close::Request,
        _: &mut driver::Local<'d>,
    ) {
        if let Some(bind) = self.bind(id) {
            self.retire(bind, Some(error::Kind::Transport { errno: error }));
        }
    }

    fn clear_recv(
        &self,
        conn: conn::Id<'d, ID>,
        reason: close::Reason,
        work: Work<'_, 'd>,
        driver: &mut driver::Local<'d>,
    ) -> egress::Cleared {
        let Some(Link::Retiring(mut retiring)) = self.link.get() else {
            return egress::Cleared::Done;
        };
        if retiring.token != conn {
            return egress::Cleared::Done;
        }
        let mode = match retiring.error {
            Some(cause) => queries::Retirement::Fail(cause),
            None => queries::Retirement::from_close(reason),
        };
        let now = driver.driver_ref().clock().now();
        match retiring.peer.retire(
            driver.state_token(),
            mode,
            now,
            work,
            &mut retiring.branches,
        ) {
            queries::RetireStream::Done => {
                self.link.set(None);
                egress::Cleared::Done
            }
            queries::RetireStream::Retry => {
                self.link.set(Some(Link::Retiring(retiring)));
                egress::Cleared::Retry
            }
        }
    }

    fn disconnect(
        &mut self,
        proof: conn::Retired<'d, ID, Self>,
        _: slot::Occupied<'_, impl AsMut<Self::ConnState>>,
        _: &close::Reason,
        _: &mut Option<conn::Transmit>,
        _: &mut driver::Local<'d>,
    ) {
        let conn = proof.connection();
        if self.link.get().is_some_and(|link| link.token() == conn) {
            self.link.set(None);
        }
    }

    fn maintenance(&mut self) -> Option<impl Maintain<'d>> {
        Some(&*self)
    }

    fn stopping(&mut self) -> Option<impl app::Stop> {
        Some(&*self)
    }
}

impl<'w, 'life, 's, 'd: 'life + 'w, ID: Identity + 'd, const LANES: usize, const N: usize, W>
    app::Requests<'w, 'd, W, ID> for Logic<'life, 's, 'd, ID, LANES, N>
where
    W: wire::Spec + 'd,
{
    fn drain(
        &self,
        _: &mut session::Connection<'w, 'd, ID, Self, W>,
        reqs: &mut request::Requests<'_, '_, 'd, Self::Send, ID>,
        token: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        let Some(mut bind) = self.bind(reqs.connection()) else {
            reqs.close(close::Directive::reconnect(close::Reason::EndpointRetired));
            return;
        };
        let now = reqs.now();
        bind.blocked = false;
        while let Some((id, next)) = bind.ids.next() {
            let sent = bind.peer.submit(token, now, id, reqs, &mut bind.blocked);
            match sent {
                Submission::Committed | Submission::Rejected => {
                    bind.ids = next;
                }
                Submission::Deferred => break,
            }
        }
        self.link.set(Some(Link::Open(bind)));
        if let Some(reason) = Self::close(bind, bind.peer.status(token)) {
            reqs.close(close::Directive::reconnect(reason));
        }
    }
}

impl<'w, 'life, 's, 'd: 'life + 'w, ID: Identity + 'd, const LANES: usize, const N: usize, W>
    app::Connected<'w, 'd, W, ID, (), index::Server> for Logic<'life, 's, 'd, ID, LANES, N>
where
    W: wire::Spec + 'd,
{
    fn connect(
        &mut self,
        (server, id, ready): (index::Server, conn::Id<'d, ID>, ready::Target<'d>),
        _: &mut Self::ConnState,
        _: &conn::Closing,
        _: Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) {
        let store = self.root;
        let peer = store.peer(server);
        let start = self.random.start(&id);
        self.link.set(Some(Link::Open(Bind {
            token: id,
            peer,
            wake: ready,
            ids: Cursor::new(start),
            blocked: false,
        })));
    }
}

impl<'w, 'life, 's, 'd: 'life + 'w, ID: Identity + 'd, const LANES: usize, const N: usize, W>
    app::Exhausted<'w, 'd, W, ID> for Logic<'life, 's, 'd, ID, LANES, N>
where
    W: wire::Spec + 'd,
{
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, ID>,
        cause: open::Exhaustion,
        driver: &mut driver::Local<'d>,
    ) {
        self.root
            .queries
            .exhaust_tcp(driver.state_token(), error::Kind::Opening(cause));
    }
}
