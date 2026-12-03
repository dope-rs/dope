use crate::common::{recovery, retry, runtime::Error, suite::peers::tls};
use dope::core::{
    driver::{life::creation, route, schedule::clock},
    executor::{
        Build as _,
        drive::clock::{Bound, Span},
        session::{self, Session},
    },
    io::datagram::ReceiveError,
};
use dope::manifold::network::datagram::{self, send};
use dope_quic::runtime::mux::handler::writable;
use dope_quic::{
    config,
    conn::{
        id,
        life::options::Options,
        scope::Access,
        stream::{self, Event},
        wire::ingress::events,
    },
    errors,
    proto::datagram::Sealed,
    runtime::{
        endpoint::{self, Endpoint, client, owner, server},
        mux::{self, handler},
        receive,
    },
    stream::release,
};
use dope_test::harness::scenario::TIMEOUT;
use o3::buffer::hold::evidence;
use std::{convert::Infallible, net::SocketAddr, pin::Pin, time::Duration};

pub const CID: [u8; 8] = [1, 2, 3, 4, 5, 6, 7, 8];

#[derive(Default)]
pub struct Events<'d, const ID: u8> {
    pub established: Vec<id::Handle<id::Driver<'d>, ID>>,
    pub streams: Vec<(id::Handle<id::Driver<'d>, ID>, Event)>,
    pub datagrams: Vec<(id::Handle<id::Driver<'d>, ID>, Vec<u8>)>,
    pub deferred: Option<Vec<(id::Handle<id::Driver<'d>, ID>, Option<Event>)>>,
    pub accepted: Vec<(SocketAddr, usize, handler::Shape)>,
    pub settled: Vec<(SocketAddr, usize, usize)>,
    pub transmitted: Vec<errors::Transmit<id::Driver<'d>, ID>>,
    pub error: Option<Error>,
}

impl<'d, const ID: u8> Events<'d, ID> {
    fn fail(&mut self, error: Error) {
        if let Some(prior) = &self.error
            && prior.rank() <= error.rank()
        {
            return;
        }
        self.error = Some(error);
    }

    fn settle(&mut self, to: SocketAddr, outcome: &send::Outcome, payload: &[u8]) {
        use send::Outcome;

        let error = match outcome {
            Outcome::Sent(_) => {
                self.settled
                    .push((to, payload.as_ptr() as usize, payload.len()));
                return;
            }
            Outcome::Shutdown => return,
            Outcome::Failed(error) => Error::NativeSend(*error),
            Outcome::GsoFailed(error) => Error::NativeGso(*error),
            Outcome::Submit(error) => Error::NativeSubmit(*error),
        };
        self.fail(error);
    }

    fn into_error(self) -> Option<Error> {
        match (self.error, self.transmitted.into_iter().next()) {
            (Some(error), _) if error.rank() == 0 => Some(error),
            (_, Some(error)) => Some(Error::Output(error.into_parts().1)),
            (error, None) => error,
        }
    }
}

impl<'d, const ID: u8> handler::Handler<'d, ID, Vec<u8>, id::Driver<'d>> for &mut Events<'d, ID> {
    type Connection = ();
    type Writable = writable::Off;
    const ESTABLISHED: bool = true;
    const DATAGRAMS: bool = true;
    const STREAMS: bool = true;
    const SOCKET: bool = true;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: Access<'scope, 'd, ID, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, ID>,
    ) -> Option<Self::Connection> {
        Some(())
    }

    fn established<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut Self::Connection,
        _: Access<'scope, 'd, ID, Vec<u8>>,
        handle: id::Handle<id::Driver<'d>, ID>,
        _: clock::Moment<'d>,
    ) {
        self.get_mut().established.push(handle);
    }

    fn datagram<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut Self::Connection,
        _: Access<'scope, 'd, ID, Vec<u8>>,
        handle: id::Handle<id::Driver<'d>, ID>,
        data: Vec<u8>,
        _: clock::Moment<'d>,
    ) {
        let this = self.get_mut();
        this.datagrams.push((handle, data));
        if let Some(events) = &mut this.deferred {
            events.push((handle, None));
        }
    }

    fn stream<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut Self::Connection,
        _: Access<'scope, 'd, ID, Vec<u8>>,
        handle: id::Handle<id::Driver<'d>, ID>,
        event: stream::BoundEvent<'scope>,
        _: clock::Moment<'d>,
    ) -> mux::Disposition {
        let event = event.event();
        let this = self.get_mut();
        this.streams.push((handle, event));
        if let Some(events) = &mut this.deferred {
            events.push((handle, Some(event)));
            if matches!(event, Event::Readable { .. }) {
                return mux::Disposition::Defer;
            }
        }
        mux::Disposition::Accept
    }

    fn packet_error(self: Pin<&mut Self>, _: SocketAddr, error: errors::Receive, _: usize) {
        self.get_mut().fail(Error::Receive(error));
    }

    fn accepted(
        self: Pin<&mut Self>,
        _: id::Domain<id::Driver<'d>, ID>,
        _: <id::Driver<'d> as id::Temporal>::Queued<ID>,
        to: SocketAddr,
        bytes: usize,
        shape: handler::Shape,
    ) {
        self.get_mut().accepted.push((to, bytes, shape));
    }

    fn settled_queued(
        self: Pin<&mut Self>,
        _: id::Domain<id::Driver<'d>, ID>,
        _: <id::Driver<'d> as id::Temporal>::Queued<ID>,
        to: SocketAddr,
        outcome: &send::Outcome,
        payload: &[u8],
        _: clock::Moment<'d>,
    ) {
        self.get_mut().settle(to, outcome, payload);
    }

    fn settled_flight(
        self: Pin<&mut Self>,
        _: id::Domain<id::Driver<'d>, ID>,
        _: <id::Driver<'d> as id::Temporal>::Flight<ID>,
        to: SocketAddr,
        outcome: &send::Outcome,
        payload: &[u8],
        _: clock::Moment<'d>,
    ) {
        self.get_mut().settle(to, outcome, payload);
    }

    fn transmit(self: Pin<&mut Self>, error: errors::Transmit<id::Driver<'d>, ID>) {
        self.get_mut().transmitted.push(error);
    }

    fn receive_error(self: Pin<&mut Self>, _: id::Domain<id::Driver<'d>, ID>, error: ReceiveError) {
        self.get_mut().fail(Error::NativeReceive(error));
    }

    fn rejected(
        self: Pin<&mut Self>,
        _: id::Domain<id::Driver<'d>, ID>,
        error: datagram::RejectCause,
    ) {
        self.get_mut().fail(Error::NativeReject(error));
    }
}

impl<'d, const ID: u8> release::Sink<id::Handle<id::Driver<'d>, ID>>
    for Pin<&mut &mut Events<'d, ID>>
{
    type Mode = evidence::Off;
}

impl<'d, 'peer, const ID: u8> events::Sink<id::Handle<id::Driver<'d>, ID>, &'peer SocketAddr>
    for Pin<&mut &mut Events<'d, ID>>
{
    fn certificate(
        &mut self,
        _: id::Handle<id::Driver<'d>, ID>,
        _: &'peer SocketAddr,
        _: &rustls::Error,
    ) {
        let this = self.as_mut().get_mut();
        if let Some(Error::Certificates(count)) = &mut this.error {
            *count += 1;
        } else {
            this.fail(Error::Certificates(1));
        }
    }
}

unsafe impl<'d, const ID: u8> endpoint::raw::Control<'d, ID, Vec<u8>> for &mut Events<'d, ID> {
    type View<'step>
        = Pin<&'step mut Events<'d, ID>>
    where
        Self: 'step,
        'd: 'step;

    unsafe fn root<'step>(owner: Pin<&'step mut Self>) -> Self::View<'step>
    where
        'd: 'step,
    {
        Pin::new(&mut **owner.get_mut())
    }
}

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
pub struct Pair<'events, 'd, 'pool> {
    #[pin]
    #[app(control)]
    pub server: Endpoint<'d, 0, &'events mut Events<'d, 0>>,
    #[pin]
    #[app(control)]
    pub client: Endpoint<
        'd,
        1,
        &'events mut Events<'d, 1>,
        Vec<u8>,
        endpoint::Idle,
        owner::Owned,
        endpoint::Native<'d, 1, &'events mut Events<'d, 1>, Vec<u8>, Sealed<'pool>>,
    >,
}

impl Pair<'_, '_, '_> {
    pub fn try_run(
        srv_opts: Options,
        cli_opts: Options,
        budget: Duration,
        body: impl for<'app, 'events, 'env, 'd, 'pool> FnOnce(
            &mut session::App<'app, 'env, 'd, Pair<'events, 'd, 'pool>, recovery::Teardown<2>>,
            id::Handle<id::Driver<'d>, 0>,
            id::Handle<id::Driver<'d>, 1>,
            Bound<Span>,
        ),
        finish: impl for<'error> FnOnce(
            Result<
                Result<session::Result<Result<(), Error>>, Error>,
                creation::Cause<'error, &'error Infallible>,
            >,
        ) -> Result<(), Error>,
    ) -> Result<(), Error> {
        let signing = config::raw::Identity::from_seed(&[0x47; 32]).map_err(Error::Identity)?;
        let public = signing.public_key();
        let serve = server::Plan::<0, receive::Copied>::new(
            retry::BIND,
            signing.server().map_err(Error::Tls)?,
            srv_opts,
            retry::ENDPOINT,
        )
        .map_err(Error::Plan)?;
        let dial = client::Plan::<1>::new(retry::BIND, retry::ENDPOINT).map_err(Error::Config)?;
        let auth = tls::client(public).map_err(Error::Tls)?;
        let settings =
            retry::Events::settings(32, (serve.as_ref(), dial.as_ref())).map_err(Error::Claim)?;
        let mut teardown =
            recovery::Teardown::new([route::Id::fixed::<0>(), route::Id::fixed::<1>()]);
        let output = ().run(
            settings,
            (),
            (),
            &mut teardown,
            |(), _, core| {
                let mut srv_log = Events::default();
                let mut cli_log = Events::default();
                let (server, client) = {
                    let driver = core.driver();
                    (
                        serve.bind(&mut srv_log, driver).map_err(Error::Bind)?,
                        dial.bind(&mut cli_log, driver).map_err(Error::Bind)?,
                    )
                };
                let bound: Bound<Span> = budget.into();
                let remote = server.local_addr();
                let session =
                    Session::run_for(core, Pair { server, client }, TIMEOUT, |app| 'active: {
                        let client = loop {
                            let mut turn = app.turn(bound).map_err(Error::Drive)?;
                            if let Some((mut peers, step)) = turn.step() {
                                let handle = peers
                                    .client
                                    .connect_with(
                                        step.now(),
                                        remote,
                                        &auth,
                                        cli_opts,
                                        vec![0x47; 8],
                                    )
                                    .map_err(Error::Connect)?;
                                let _ = turn.finish().map_err(Error::Drive)?;
                                break handle;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .map_err(Error::Drive)?;
                        };
                        let server = loop {
                            let mut turn = app.turn(bound).map_err(Error::Drive)?;
                            if let Some((peers, _)) = turn.step() {
                                let left = peers.server.handler();
                                let right = peers.client.handler();
                                if left.error.is_some()
                                    || right.error.is_some()
                                    || !left.transmitted.is_empty()
                                    || !right.transmitted.is_empty()
                                {
                                    break 'active Ok(());
                                }
                                if let Some(&server) = left.established.first() {
                                    let (_, _, left) =
                                        peers.client.inspect(client).ok_or(Error::Connection)?;
                                    let (_, _, right) =
                                        peers.server.inspect(server).ok_or(Error::Connection)?;
                                    if left.is_ready() && right.is_ready() {
                                        let _ = turn.finish().map_err(Error::Drive)?;
                                        break server;
                                    }
                                }
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .map_err(Error::Drive)?;
                        };
                        body(app, server, client, bound);
                        Ok(())
                    });
                Ok(match session {
                    Ok(Err(error)) => Ok(Err(error)),
                    Ok(Ok(())) => Ok(match (srv_log.into_error(), cli_log.into_error()) {
                        (Some(left), Some(right)) if right.rank() < left.rank() => Err(right),
                        (Some(error), _) | (_, Some(error)) => Err(error),
                        (None, None) => Ok(()),
                    }),
                    Err(error) => Err(error),
                })
            },
            finish,
        );
        teardown.verify().map_err(Error::Retire)?;
        output
    }
}
