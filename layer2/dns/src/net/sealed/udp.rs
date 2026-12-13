use std::{marker::PhantomData, ops::ControlFlow, pin};

use dope::{
    core::{
        dope_sys::io::reactor::event,
        driver::{
            self,
            life::{self, finish},
            route::{self, Identity, kind},
            schedule::{self, app, clock, maint},
            settings,
        },
        executor::{self, session::Permit},
        io::{
            datagram::{ReceiveError, source::Source},
            event::Dispatch,
        },
        ring::{Engine, Spec},
        topology::lending,
    },
    manifold::{
        app::creation,
        network::datagram::{
            plan, send,
            socket::{self, Event, Step},
        },
    },
};
use o3::{
    base::{cell::region, num::Epoch},
    buffer::resident,
    mem::quota,
};

use crate::{
    Datagram, Packets, Report, Resolver, config,
    net::{entropy, sealed},
    storage::{
        self,
        queries::{self, receive},
    },
};

type Reported = <Engine as Spec>::Reported;

#[pin_project::pin_project]
pub(crate) struct Udp<
    'life,
    's,
    'd: 'life,
    ID: Identity,
    S: Identity,
    const LANES: usize,
    const ADDRESSES: usize,
    R: Report,
> {
    #[pin]
    socket: socket::State<'d, ID, Datagram, send::Sourced>,
    #[pin]
    resolver: Resolver<'life, 's, 'd, ID, S, LANES, ADDRESSES, R>,
    pool: Packets,
    rng: entropy::Datagram<'d>,
    report: R,
    sources: [Source; config::MAX_SERVERS],
}

impl<
    'life,
    's,
    'd,
    ID: Identity,
    S: Identity,
    const LANES: usize,
    const ADDRESSES: usize,
    R: Report,
> Udp<'life, 's, 'd, ID, S, LANES, ADDRESSES, R>
{
    pub(crate) fn bind(
        plan: plan::Plan<ID, send::Sourced, ()>,
        pool: Packets,
        db: &'life storage::State<'s, 'd, LANES, ADDRESSES>,
        rng: entropy::Datagram<'d>,
        report: R,
        ctx: &mut driver::Local<'d>,
        (seed, domains): (region::Seed<'d, ID::Path>, &'d mut resident::Domain),
    ) -> Result<Self, creation::Error> {
        let addr = db.queries.config.bind;
        let servers = &db.queries.config.servers;
        let first = Source::try_new(addr, servers.first().row().value)
            .map_err(creation::Error::DatagramSource)?;
        let mut sources = [first; config::MAX_SERVERS];
        for row in servers.entries().iter().skip(1) {
            *row.index.get_mut(&mut sources) =
                Source::try_new(addr, row.value).map_err(creation::Error::DatagramSource)?;
        }
        let socket = plan
            .prepare(ctx, seed, Epoch::INITIAL, domains)?
            .bind::<false>(addr, ctx)?;
        db.queries.bind_udp(ctx.state_token());
        Ok(Self {
            socket,
            resolver: Resolver {
                state: db,
                routes: PhantomData,
            },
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
        let db = this.resolver.state;
        if db.queries.cleanup(token, work).is_break() {
            return;
        }
        let sender = this.socket.sender_mut();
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
                (sender, this.sources),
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

    fn retire(
        self: pin::Pin<&mut Self>,
        work: maint::Work<'_, 'd>,
        now: clock::Moment<'d>,
        driver: &mut life::Lifecycle<'d, impl event::Report<Event = Reported>>,
    ) {
        let mut this = self.project();
        while let Some((_, outcome, done)) = this.socket.as_mut().sender_mut().retire(work) {
            sealed::settle(
                this.resolver.state,
                outcome,
                done,
                now,
                driver.context().state_token(),
            );
        }
    }
}

impl<'life, 's, 'd, ID: Identity, S: Identity, const L: usize, const N: usize, R: Report>
    lending::Root<'d> for Udp<'life, 's, 'd, ID, S, L, N, R>
{
    type Provider = Resolver<'life, 's, 'd, ID, S, L, N, R>;

    fn provider(self: pin::Pin<&Self>) -> pin::Pin<&Self::Provider> {
        self.project_ref().resolver
    }
}

impl<'d, ID: Identity, S: Identity, const LANES: usize, const ADDRESSES: usize, R: Report>
    executor::raw::Layout<'d> for Udp<'_, '_, 'd, ID, S, LANES, ADDRESSES, R>
{
    type Scope = PhantomData<ID>;
    type ParkPlan = ();
}

impl<'d, ID: Identity, S: Identity, const LANES: usize, const ADDRESSES: usize, R: Report>
    lending::Resume<'d> for Udp<'_, '_, 'd, ID, S, LANES, ADDRESSES, R>
{
}

// SAFETY: this root retains its exact socket through terminal completion and
// native quiescence; query storage and reports retain no native operation.
unsafe impl<'d, ID: Identity, S: Identity, const LANES: usize, const ADDRESSES: usize, R: Report>
    executor::raw::App<'d> for Udp<'_, '_, 'd, ID, S, LANES, ADDRESSES, R>
{
    type Access = ();
    const ROUTES: settings::Routes = settings::Routes::singleton::<ID>();
    const WAKE_ROUTES: settings::Routes = Self::ROUTES;
    const PARK: bool = true;

    fn dispatch<'event, 'i>(
        mut owner: pin::Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl event::Report<Event = Reported>>,
        _: Permit<'i, 'd>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>>
    where
        Self: 'i,
    {
        let clock = driver.driver_ref().clock();
        let mut this = owner.as_mut().project();
        match this.socket.as_mut().receive().dispatch(event, driver) {
            Event::Receive(Ok((addr, packet))) => receive::udp(
                &this.resolver.state.queries,
                driver.context().state_token(),
                addr,
                packet.as_ref(),
                clock.now().into_raw(),
            ),
            Event::Receive(Err(cause)) => this.report.receive(cause),
            Event::Send(member) => {
                if let Some((outcome, done)) = this.socket.settle(member)? {
                    let state = driver.context().state_token();
                    sealed::settle(this.resolver.state, outcome, done, clock.now(), state);
                }
            }
            Event::Return(flow) => return flow,
        }
        ControlFlow::Continue(())
    }

    fn parked(
        mut owner: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl event::Report<Event = Reported>>,
    ) -> ControlFlow<()> {
        let now = driver.driver_ref().clock().now();
        if !owner.socket.sender().is_accepting() {
            owner.as_mut().retire(turn.maint(), now, driver);
            owner
                .as_mut()
                .queue(now, turn.app(), driver.context().state_token());
            owner.project().socket.receive().retry_stop(&mut *driver);
            return ControlFlow::Break(());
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
                Step::Receive => owner.as_mut().project().socket.arm(turn.app(), driver),
                Step::Send => {
                    let mut socket = owner.as_mut().project().socket;
                    loop {
                        match socket.as_mut().send(turn.app(), driver) {
                            Ok(Some(_)) => {}
                            Ok(None) => break Ok(()),
                            Err(error) => break Err(error),
                        }
                    }
                }
            };
            if let Err(error) = result {
                owner.project().report.receive(ReceiveError::Submit(error));
                break;
            }
        }
        ControlFlow::Break(())
    }

    fn progress<const STOP: bool>(
        owner: pin::Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        let (socket, queries) = view.regions();
        owner.socket.progress(socket, state)?;
        if owner.resolver.state.queries.has_udp(queries, &owner.pool) {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }

    fn observed(
        owner: pin::Pin<&mut Self>,
        target: route::Erased<'d, kind::Any>,
        _: schedule::Turn<'_, 'd>,
        _: &mut region::Cells<region::Identity<'d, 1>>,
    ) -> ControlFlow<()> {
        if target.route() != ID::ROUTE {
            return ControlFlow::Continue(());
        }
        owner.project().socket.receive().resume();
        ControlFlow::Break(())
    }

    fn shutdown<'i>(
        mut owner: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl event::Report<Event = Reported>>,
        _: Permit<'i, 'd>,
    ) where
        Self: 'i,
    {
        owner.as_mut().project().socket.stop(&mut *driver);
        let now = driver.driver_ref().clock().now();
        owner.retire(turn.maint(), now, driver);
    }

    fn finish(
        owner: pin::Pin<&mut Self>,
        _: life::Install<'_, 'd>,
        proof: &mut finish::Finish<'_, 'd, impl event::Report<Event = Reported>>,
    ) {
        let mut this = owner.project();
        if proof.is_forced() || !this.socket.sender().is_empty() {
            let now = proof.clock().now();
            let (stopped, state) = proof.split();
            let mut sends = this.socket.as_mut().sender_mut().finish(stopped);
            while let Some((_, outcome, done)) = sends.pop() {
                sealed::settle(this.resolver.state, outcome, done, now, state);
            }
        }
        this.socket.receive().finish(proof);
    }
}
