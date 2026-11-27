use std::cell;

use bindings::endpoint;
use dope::core::{Errno, driver, io::transfer};
use dope::core::driver::route::Identity;
use dope::core::driver::schedule::app::Work;
use dope::manifold::client::{app, attempt, close, conn, open};
use dope::manifold::client::app::connect::Peer;
use dope::manifold::client::app::{failure, request};
use dope::manifold::client::session::app::drain::Ready;
use dope::manifold::client::session::codec::{Finish, Step, staging};
use dope::manifold::client::session::{policy, protocol, response, turns};
use dope::manifold::service::bindings;
use dope::manifold::network::connection::egress;
use o3::{
    base::{cell::region, time::Positive},
    buffer,
    buffer::{Read as _, hold, resident},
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

type Owner<'life, 's, 'd, L, ID, const LANES: usize, const N: usize> =
    endpoint::State<'life, 'd, storage::State<'s, 'd, LANES, N>, L, ID, CONNECTIONS>;

type Context<'a, 'd, ID> = turns::Context<'a, 'd, (), Frame, ID>;

const CONNECTIONS: usize = stream::CONNECTIONS;

pub(crate) struct Logic<'life, 's, 'd: 'life, ID: Identity, const LANES: usize, const N: usize> {
    codec: codec::Prefix,
    random: entropy::Stream<'d>,
    link: cell::Cell<Option<Link<'life, 's, 'd, ID, LANES, N>>>,
}

impl<'life, 's, 'd: 'life, ID: Identity, const LANES: usize, const N: usize>
    Logic<'life, 's, 'd, ID, LANES, N>
{
    pub(crate) const fn new(random: entropy::Stream<'d>) -> Self {
        Self {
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

    fn reject(ctx: &mut Context<'_, 'd, ID>) {
        ctx.request(close::Directive::reconnect(close::Reason::Protocol));
    }


    fn fail(
        owner: &mut Owner<'life, 's, 'd, Self, ID, LANES, N>,
        cause: codec::Error,
        ctx: &mut Context<'_, 'd, ID>,
    ) -> response::Direct {
        let logic = owner.logic();
        if let Some(bind) = logic.bind(ctx.conn_id) {
            logic.retire(bind, Some(error::Kind::Stream(cause)));
        }
        Self::reject(ctx);
        response::Direct::Committed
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
    protocol::Spec<'life, 'd, storage::State<'s, 'd, LANES, N>, ID, CONNECTIONS>
    for Logic<'life, 's, 'd, ID, LANES, N>
{
    type Codec = codec::Prefix;
    type Requests = request::Enabled;
    type Response = response::Immediate;
    type Connect = Peer;
    type ConnState = ();
    type Failure = failure::Controlled;
    type Receipt = ();
    type Send = Frame;

    fn codec<'a>(owner: &'a Owner<'life, 's, 'd, Self, ID, LANES, N>) -> &'a Self::Codec {
        &owner.logic().codec
    }

    fn decode<S>(
        owner: &mut Owner<'life, 's, 'd, Self, ID, LANES, N>,
        _: conn::Id<'d, ID>,
        storage: &mut S,
        _: &mut (),
        _: &resident::Budget<'d>,
        limit: staging::Limit,
        ctx: &mut Context<'_, 'd, ID>,
    ) -> Step<response::Direct>
    where
        S: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        let count = codec::Prefix::required(storage.as_ref());
        if storage.as_ref().len() < count.get() {
            return Step::wait(storage, limit, Some(count.get()));
        }
        let input = match buffer::Input::from(storage)
            .try_prefix::<{ transfer::MAX_BYTES as u32 }>(size_of::<u16>(), count)
        {
            Ok(input) => input,
            Err(error) => {
                return Step::rejected(Self::fail(owner, codec::Error::Input(error), ctx));
            }
        };
        'packet: {
            let logic = owner.logic();
            let Some(bind) = logic.bind(ctx.conn_id) else {
                Self::reject(ctx);
                break 'packet;
            };
            let now = ctx.now();
            let frame = input.view();
            let status = match bind
                .peer
                .try_recv(ctx.parts().driver.state_token(), frame.as_slice(), now)
            {
                Ok(status) => status,
                Err(cause) => {
                    logic.retire(
                        bind,
                        Some(error::Kind::Malformed(error::Malformed::Packet(cause))),
                    );
                    Self::reject(ctx);
                    break 'packet;
                }
            };
            if let Some(reason) = Self::close(bind, status) {
                ctx.request(close::Directive::reconnect(reason));
            }
        }
        Step::item(input, response::Direct::Committed)
    }

    fn decode_eof<S>(
        owner: &mut Owner<'life, 's, 'd, Self, ID, LANES, N>,
        input: &mut (S, ()),
        _: &resident::Budget<'d>,
        _: staging::Limit,
        ctx: &mut Context<'_, 'd, ID>,
    ) -> Result<Finish<response::Direct>, response::Direct>
    where
        S: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        match codec::Prefix::finish(input.0.as_ref()) {
            Ok(()) => Ok(Finish::Empty),
            Err(error) => Err(Self::fail(owner, error, ctx)),
        }
    }
}

impl<'life, 's, 'd: 'life, ID: Identity, const LANES: usize, const N: usize>
    policy::Exhausted<'life, 'd, storage::State<'s, 'd, LANES, N>, ID, CONNECTIONS>
    for Logic<'life, 's, 'd, ID, LANES, N>
{
    fn exhaust(
        owner: &mut Owner<'life, 's, 'd, Self, ID, LANES, N>,
        _: attempt::Completion<'_, 'd, ID>,
        cause: open::Exhaustion,
        driver: &mut driver::Local<'d>,
    ) {
        owner
            .root()
            .queries
            .exhaust_tcp(driver.state_token(), error::Kind::Opening(cause));
    }
}

impl<'life, 's, 'd: 'life, ID: Identity, const LANES: usize, const N: usize>
    policy::Output<'life, 'd, storage::State<'s, 'd, LANES, N>, ID, CONNECTIONS>
    for Logic<'life, 's, 'd, ID, LANES, N>
{
    fn sent(
        owner: &mut Owner<'life, 's, 'd, Self, ID, LANES, N>,
        conn: conn::Id<'d, ID>,
        pending: egress::Pending,
        token: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        if pending == egress::Pending::Absent
            && let Some(bind) = owner.logic().bind(conn)
            && bind.peer.status(token).pending_for_server
        {
            bind.wake.wake();
        }
    }

    fn flush<'w, W: dope::manifold::network::wire::Spec + 'w>(
        owner: &mut Owner<'life, 's, 'd, Self, ID, LANES, N>,
        ctx: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send, ID>,
        _: dope::manifold::client::session::Input,
        _: &W::Connection<'w, ID>,
    ) {
        let logic = owner.logic();
        if let Some(bind) = logic.bind(ctx.conn_id)
            && let Some(reason) = Self::close(bind, bind.peer.status(ctx.parts().driver.state_token()))
        {
            ctx.request(close::Directive::reconnect(reason));
        }
    }

    fn cancel(
        owner: &Owner<'life, 's, 'd, Self, ID, LANES, N>,
        payload: o3::mem::slot::Occupied<'_, Self::Send>,
        token: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        let id = payload.cancel();
        drop(payload);
        owner.root().queries.undo_stream(token, id);
    }
}

impl<'life, 's, 'd: 'life, ID: Identity, const LANES: usize, const N: usize>
    policy::Requests<'life, 'd, storage::State<'s, 'd, LANES, N>, ID, CONNECTIONS>
    for Logic<'life, 's, 'd, ID, LANES, N>
{
    fn drain(
        owner: &Owner<'life, 's, 'd, Self, ID, LANES, N>,
        reqs: &mut request::Requests<'_, '_, 'd, Self::Send, ID>,
        token: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        let logic = owner.logic();
        let Some(mut bind) = logic.bind(reqs.connection()) else {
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
        logic.link.set(Some(Link::Open(bind)));
        if let Some(reason) = Self::close(bind, bind.peer.status(token)) {
            reqs.close(close::Directive::reconnect(reason));
        }
    }
}

impl<'life, 's, 'd: 'life, ID: Identity, const LANES: usize, const N: usize>
    policy::Peer<'life, 'd, storage::State<'s, 'd, LANES, N>, ID, CONNECTIONS>
    for Logic<'life, 's, 'd, ID, LANES, N>
{
    type Addr = index::Server;

    fn connect(
        owner: &mut Owner<'life, 's, 'd, Self, ID, LANES, N>,
        server: Self::Addr,
        ctx: &mut Context<'_, 'd, ID>,
    ) {
        let store = owner.root();
        let logic = owner.logic_mut();
        let peer = store.peer(server);
        let start = logic.random.start(&ctx.conn_id);
        logic.link.set(Some(Link::Open(Bind {
            token: ctx.conn_id,
            peer,
            wake: ctx.wake_target(),
            ids: Cursor::new(start),
            blocked: false,
        })));
    }
}

impl<'life, 's, 'd: 'life, ID: Identity, const LANES: usize, const N: usize>
    policy::Lifecycle<'life, 'd, storage::State<'s, 'd, LANES, N>, ID, CONNECTIONS>
    for Logic<'life, 's, 'd, ID, LANES, N>
{
    type Drain = Ready;

    fn quarantine(
        owner: &Owner<'life, 's, 'd, Self, ID, LANES, N>,
        conn: conn::Id<'d, ID>,
        _: &mut Self::ConnState,
        reason: close::Reason,
        token: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        let logic = owner.logic();
        let Some(link) = logic.link.get().filter(|link| link.token() == conn) else {
            return;
        };
        let cause = error::Kind::Close { reason };
        if cause.is_terminal() {
            owner.root().queries.exhaust_tcp(&mut token.1, cause);
        }
        if let Link::Open(bind) = link {
            logic.retire(bind, None);
        }
    }

    fn io_fail(
        owner: &mut Owner<'life, 's, 'd, Self, ID, LANES, N>,
        error: Errno,
        ctx: &mut Context<'_, 'd, ID>,
    ) {
        let logic = owner.logic();
        if let Some(bind) = logic.bind(ctx.conn_id) {
            logic.retire(bind, Some(error::Kind::Transport { errno: error }));
        }
    }

    fn clear_recv<'turn>(
        owner: &Owner<'life, 's, 'd, Self, ID, LANES, N>,
        conn: conn::Id<'d, ID>,
        reason: close::Reason,
        ctx: &mut turns::Retirement<'_, 'turn, 'd>,
    ) -> egress::Cleared {
        let logic = owner.logic();
        let Some(Link::Retiring(retiring)) = logic.link.get() else {
            return egress::Cleared::Done;
        };
        if retiring.token != conn {
            return egress::Cleared::Done;
        }
        let (retiring, progress) = retiring.clear(reason, ctx);
        logic.link.set(retiring.map(Link::Retiring));
        progress
    }

    fn disconnect(
        owner: &mut Owner<'life, 's, 'd, Self, ID, LANES, N>,
        ctx: turns::Retired<'_, 'd, Self::ConnState, ID, Owner<'life, 's, 'd, Self, ID, LANES, N>>,
    ) {
        let logic = owner.logic_mut();
        let conn = ctx.connection();
        if logic.link.get().is_some_and(|link| link.token() == conn) {
            logic.link.set(None);
        }
    }
}

impl<'life, 's, 'd: 'life, ID: Identity, const LANES: usize, const N: usize>
    policy::Scheduling<'life, 'd, storage::State<'s, 'd, LANES, N>, ID, CONNECTIONS>
    for Logic<'life, 's, 'd, ID, LANES, N>
{
    fn park<'turn>(
        owner: &mut Owner<'life, 's, 'd, Self, ID, LANES, N>,
        work: Work<'turn, 'd>,
        token: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        let logic = owner.logic_mut();
        let Some(Link::Open(bind)) = logic.link.get() else {
            return;
        };
        let status = bind.peer.status(&mut token.1);
        let pending = status.pending_for_server && !bind.blocked && bind.ids.next().is_some();
        if (pending || Self::close(bind, status).is_some()) && work.permit().is_some() {
            bind.wake.wake();
        }
    }

    fn shutdown(owner: &mut Owner<'life, 's, 'd, Self, ID, LANES, N>) {
        if let Some(Link::Open(bind)) = owner.logic().link.get() {
            bind.wake.wake();
        }
    }

    fn inbound(
        owner: &Owner<'life, 's, 'd, Self, ID, LANES, N>,
        _: conn::Id<'d, ID>,
        _: &Self::ConnState,
        _: Positive,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> app::Inbound {
        app::Inbound::Awaiting(owner.root().queries.config.query.attempt_timeout)
    }
}
