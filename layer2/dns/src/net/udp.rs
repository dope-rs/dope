use dope::core::dope_sys::{io::reactor::event, table::token::host};
use dope::core::driver::retained::flight::Arena;
use std::{borrow::Borrow as _, marker::PhantomData, net, ops::ControlFlow, pin};

use dope::{
    core::{
        driver::{
            self,
            life::{self, finish},
            route::{self, Identity, kind},
            schedule::{self, app, clock},
            settings,
        },
        executor,
        io::{
            datagram::{ReceiveError, source::Source},
            event::{Dispatch, Selected},
            transfer::Length as _,
        },
        topology::lending,
    },
    manifold::{
        app::creation,
        network::datagram::{
            packet, plan, send,
            socket::{self, Complete as _, Step},
        },
    },
};
use o3::{
    base::cell::region,
    buffer::pool::{Pool, Width, owners::Plain, state::Uninit},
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

type Reported = <Arena as host::raw::Drain>::Reported;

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
    socket: socket::raw::State<'d, ID, frames::Datagram, send::Sourced>,
    db: &'life storage::State<'s, 'd, LANES, ADDRESSES>,
    pool: Pool<Uninit, Plain<Width<{ frames::MAX_QUERY_BYTES }>>>,
    rng: entropy::Datagram<'d>,
    report: R,
    sources: [Source; config::MAX_SERVERS],
}

impl<'life, 's, 'd: 'life, ID: Identity, const LANES: usize, const ADDRESSES: usize, R: Report>
    Udp<'life, 's, 'd, ID, LANES, ADDRESSES, R>
{
    pub(crate) fn bind(
        plan: plan::Plan<ID, send::Sourced>,
        pool: Pool<Uninit, Plain<Width<{ frames::MAX_QUERY_BYTES }>>>,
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

    fn queue(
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

impl<'life, 's, 'd: 'life, ID: Identity, const LANES: usize, const ADDRESSES: usize, R: Report>
    executor::raw::Layout<'d> for Udp<'life, 's, 'd, ID, LANES, ADDRESSES, R>
{
    type Scope = PhantomData<ID>;
    type ParkPlan = ();
}

// SAFETY: stopped quiescence leaves only terminal send owners and the receive
// arm, both reclaimed directly by this root before its storage is released.
unsafe impl<
    'life,
    's,
    'd: 'life,
    ID: Identity,
    const LANES: usize,
    const ADDRESSES: usize,
    R: Report,
> lending::raw::Resume<'d> for Udp<'life, 's, 'd, ID, LANES, ADDRESSES, R>
{
}

// SAFETY: this root retains its exact socket through terminal completion and
// native quiescence; query storage and reports retain no native operation.
unsafe impl<
    'life,
    's,
    'd: 'life,
    ID: Identity,
    const LANES: usize,
    const ADDRESSES: usize,
    R: Report,
> executor::raw::App<'d> for Udp<'life, 's, 'd, ID, LANES, ADDRESSES, R>
{
    const ROUTES: settings::Routes = settings::Routes::singleton::<ID>();
    const WAKE_ROUTES: settings::Routes = Self::ROUTES;
    const PARK: bool = true;

    fn dispatch<'event>(
        mut owner: pin::Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl event::Report<Event = Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        let now = driver.driver_ref().clock().now();
        let mut this = owner.as_mut().project();
        let received = match event.select() {
            Selected::RecvData(member) => {
                member.complete::<false>(this.socket.as_mut().receive(), &mut *driver)?
            }
            Selected::RecvEof(member) => {
                member.complete::<true>(this.socket.as_mut().receive(), &mut *driver)?
            }
            Selected::RecvCancelled(member) => {
                member.complete::<false>(this.socket.as_mut().receive(), &mut *driver)?
            }
            Selected::RecvExhausted(member) => {
                member.complete::<false>(this.socket.as_mut().receive(), &mut *driver)?
            }
            Selected::RecvStarved(member) => {
                member.complete::<false>(this.socket.as_mut().receive(), &mut *driver)?
            }
            Selected::RecvFailed(member) => {
                member.complete::<false>(this.socket.as_mut().receive(), &mut *driver)?
            }
            Selected::SendOwned(member) => {
                if let Some((outcome, done)) = this.socket.settle(member)? {
                    Self::settle(this.db, outcome, done, now, driver.context().state_token());
                }
                return ControlFlow::Continue(());
            }
            other => return ControlFlow::Break(other.dispatch()),
        };
        if let Some(packet) = received {
            owner.packet(packet, now, driver.context().state_token());
        }
        ControlFlow::Continue(())
    }

    unsafe fn park<'app, 'driver, 'turn>(
        mut owner: pin::Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl event::Report<Event = Reported>>,
    ) where
        'd: 'driver + 'turn,
    {
        let now = driver.driver_ref().clock().now();
        if !owner.socket.sender().is_accepting() {
            let mut this = owner.as_mut().project();
            while let Some((_, outcome, done)) =
                this.socket.as_mut().sender_mut().retire(turn.maint())
            {
                Self::settle(this.db, outcome, done, now, driver.context().state_token());
            }
            owner
                .as_mut()
                .queue(now, turn.app(), driver.context().state_token());
            owner.project().socket.receive().retry_stop(&mut *driver);
            return;
        }
        let steps = owner.as_mut().project().socket.steps(turn.app());
        for step in steps {
            let result = match step {
                Step::Application => {
                    owner
                        .as_mut()
                        .queue(now, turn.app(), driver.context().state_token());
                    Ok(())
                }
                Step::Receive => {
                    // SAFETY: App retains this exact installed socket until finish.
                    unsafe {
                        owner
                            .as_mut()
                            .project()
                            .socket
                            .arm(turn.app(), &mut *driver)
                    }
                }
                Step::Send => {
                    let mut socket = owner.as_mut().project().socket;
                    loop {
                        // SAFETY: App retains all accepted send storage until terminal CQ or finish.
                        match unsafe { socket.as_mut().send(turn.app(), &mut *driver) } {
                            Ok(Some(_)) => {}
                            Ok(None) => break Ok(()),
                            Err(error) => break Err(error),
                        }
                    }
                }
            };
            if let Err(error) = result {
                owner.packet(
                    Err(ReceiveError::Submit(error)),
                    now,
                    driver.context().state_token(),
                );
                return;
            }
        }
    }

    fn progress<const STOP: bool>(
        owner: pin::Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        let socket = owner.socket.progress(&view.regions().0, state);
        let runnable = owner
            .db
            .queries
            .has_udp(&view.regions().1, owner.pool.available());
        socket?;
        if runnable {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }

    unsafe fn activate<'app, 'driver, 'turn>(
        owner: pin::Pin<&'app mut Self>,
        target: route::Erased<'d, kind::Any>,
        _: schedule::Turn<'turn, 'd>,
        _: &'driver mut life::Lifecycle<'d, impl event::Report<Event = Reported>>,
    ) -> ControlFlow<()>
    where
        'd: 'driver + 'turn,
    {
        if target.route() != ID::ROUTE {
            return ControlFlow::Continue(());
        }
        owner.project().socket.receive().resume();
        ControlFlow::Break(())
    }

    fn shutdown(
        owner: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl event::Report<Event = Reported>>,
    ) {
        let mut this = owner.project();
        this.socket.as_mut().stop(&mut *driver);
        let now = driver.driver_ref().clock().now();
        while let Some((_, outcome, done)) = this.socket.as_mut().sender_mut().retire(turn.maint())
        {
            Self::settle(this.db, outcome, done, now, driver.context().state_token());
        }
    }

    fn finish(
        owner: pin::Pin<&mut Self>,
        _: life::Install<'_, 'd>,
        proof: &mut finish::Finish<'_, 'd, impl event::Report<Event = Reported>>,
    ) {
        let mut this = owner.project();
        if proof.is_forced() || !this.socket.sender().is_empty() {
            let mut sends = this.socket.as_mut().sender_mut().finish(proof);
            let now = proof.clock().now();
            while let Some((_, outcome, done)) = sends.next() {
                Self::settle(this.db, outcome, done, now, proof.state_token());
            }
        }
        this.socket.receive().finish(proof);
    }
}
