use std::{borrow::Borrow as _, net, pin};

use dope::{
    core::{
        driver::{
            self,
            route::Identity,
            schedule::{app, clock},
        },
        io::{
            datagram::{ReceiveError, source::Source},
            transfer::Length as _,
        },
    },
    manifold::{
        app::creation,
        network::datagram::{self, packet, plan, send},
    },
};
use o3::{
    base::cell::region,
    buffer::pool::{self, owners, state},
    mem::{quota, slot},
};

use crate::{
    Report, config,
    lookup::error,
    net::entropy,
    storage::{
        self,
        queries::{self, receive},
    },
    wire::frames,
};

mod raw;

pub(crate) type Pool =
    pool::Pool<state::Uninit, owners::Plain<pool::Width<{ frames::MAX_QUERY_BYTES }>>>;

#[pin_project::pin_project]
pub(crate) struct Udp<
    'life,
    's,
    'd: 'life,
    ID: Identity,
    const LANES: usize,
    const ADDRESSES: usize,
    R: Report,
> {
    #[pin]
    socket: datagram::Socket<'d, ID, frames::Datagram, send::Sourced>,
    db: &'life storage::State<'s, 'd, LANES, ADDRESSES>,
    pool: Pool,
    rng: entropy::Datagram<'d>,
    report: R,
    sources: [Source; config::MAX_SERVERS],
}

impl<'life, 's, 'd: 'life, ID: Identity, const LANES: usize, const ADDRESSES: usize, R: Report>
    Udp<'life, 's, 'd, ID, LANES, ADDRESSES, R>
{
    pub(crate) fn bind(
        plan: plan::Plan<ID, send::Sourced>,
        pool: Pool,
        db: &'life storage::State<'s, 'd, LANES, ADDRESSES>,
        addr: net::SocketAddr,
        rng: entropy::Datagram<'d>,
        report: R,
        ctx: &mut driver::Local<'d>,
    ) -> Result<Self, creation::Error> {
        let servers = &db.queries.config.servers;
        let first = Source::try_new(addr, servers.first().address())
            .map_err(creation::Error::DatagramSource)?;
        let mut sources = [first; config::MAX_SERVERS];
        for (server, peer) in servers.iter().skip(1) {
            *server.get_mut(&mut sources) =
                Source::try_new(addr, peer).map_err(creation::Error::DatagramSource)?;
        }
        let socket = plan.prepare(ctx)?.bind(addr, ctx)?;
        db.queries.bind_udp(ctx.state_token());
        Ok(Self {
            socket,
            db,
            pool,
            rng,
            report,
            sources,
        })
    }

    fn send_requests(
        self: pin::Pin<&mut Self>,
        now: clock::Moment<'d>,
        work: app::Work<'_, 'd>,
        token: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        let this = self.project();
        let db = *this.db;
        if db.queries.cleanup(token, work).is_break() {
            return;
        }
        let mut socket = this.socket;
        loop {
            let Some(buf) = this.pool.cursor() else {
                return;
            };
            let next = db.queries.admit_udp(
                token,
                now.into_raw(),
                work,
                buf,
                this.rng,
                socket.as_mut(),
                this.sources,
            );
            match next {
                quota::Admission::Item(queries::Submission::Committed) => {}
                quota::Admission::Item(queries::Submission::Deferred)
                | quota::Admission::Item(queries::Submission::Failed(_))
                | quota::Admission::Empty
                | quota::Admission::Exhausted => return,
            }
        }
    }

    fn packet<'turn>(
        self: pin::Pin<&mut Self>,
        packet: Result<(net::SocketAddr, packet::Packet<'turn, 'd>), ReceiveError>,
        now: clock::Moment<'d>,
        token: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        let this = self.project();
        let (addr, packet) = match packet {
            Ok(packet) => packet,
            Err(cause) => {
                this.report.receive(cause);
                return;
            }
        };
        receive::udp(
            &this.db.queries,
            token,
            addr,
            packet.as_ref(),
            now.into_raw(),
        );
    }

    fn settle(
        db: &storage::State<'s, 'd, LANES, ADDRESSES>,
        state: send::Outcome,
        done: slot::Occupied<'_, send::Payload<frames::Datagram>>,
        at: clock::Moment<'d>,
        token: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        let expected = done.value.len();
        let cause = match state {
            send::Outcome::Sent(sent) if expected == sent => return,
            send::Outcome::Sent(sent) => {
                error::Kind::Datagram(error::Datagram::Partial { sent, expected })
            }
            send::Outcome::Failed(errno) | send::Outcome::GsoFailed(errno) => {
                error::Kind::Transport { errno }
            }
            send::Outcome::Submit(error) => error::Kind::Datagram(error::Datagram::Submit(error)),
            send::Outcome::Shutdown => error::Kind::Datagram(error::Datagram::Shutdown),
        };
        let datagram: &frames::Datagram = done.value.borrow();
        let (id, epoch) = datagram.transaction();
        let addr = done.destination;
        drop(done);
        db.queries
            .fail_udp(token, id, epoch, addr, cause, at.into_raw());
    }
}
