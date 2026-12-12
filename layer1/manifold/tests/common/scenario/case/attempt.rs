use dope_manifold::network::conn::egress::metadata::Queue;
use o3::mem::slot;
use std::{marker, net};

use crate::common::manifold::client::{self, connect::dial::empty::Trace};
use o3::{base::cell::region, buffer::storage::Shared};

use dope_core::driver::{
    self,
    route::{self, Identity, KeyTag, lease, table::conn::Capacity},
    settings::{self, claim, errors},
    storage,
};
use dope_manifold::{
    app::{
        creation, env,
        receive::{self, limits},
    },
    client::{
        app::{self, connect, failure, request, resume},
        attempt::{self, queue::mailbox},
        close,
        conn::{self, engine, open},
        side,
    },
    network::{
        conn::pool::change,
        wire::{self, receive::Chunk},
    },
    service::bindings::failures,
    timing::Throughput,
};
use dope_net::{Transport as _, link::egress::Config, tcp};
use dope_test::harness::observe;
use o3::depot::{
    arena::slab::{self, key::Parts},
    capacity,
};

#[derive(Debug)]
pub enum Failure<'d, ID: Identity> {
    Attempt(mailbox::Error<'d, ID>),
    Engine(creation::Error),
}

type Client<'source, 'w, 'd, ID, N, C, O, E = env::Bundle<tcp::Tcp, wire::Identity, Throughput>> =
    engine::Machine<'w, 'd, ID, N, &'source mailbox::Domain<'d, tcp::Tcp, C, O, ID>, E>;
type Started<'source, 'w, 'd, ID, N, E> = (
    Client<'source, 'w, 'd, ID, N, (), (), E>,
    mailbox::Lease<'source, 'd, tcp::Tcp, (), (), ID>,
);

pub struct Attempt {
    address: net::SocketAddr,
    stream: tcp::StreamConfig,
}

impl Attempt {
    pub const fn new(address: net::SocketAddr) -> Self {
        Self {
            address,
            stream: tcp::StreamConfig {
                recv_buffer_size: None,
                send_buffer_size: None,
                no_delay: None,
                keep_alive: None,
                keep_alive_idle: None,
                keep_alive_interval: None,
                keep_alive_retries: None,
            },
        }
    }

    pub const fn stream(mut self, stream: tcp::StreamConfig) -> Self {
        self.stream = stream;
        self
    }

    pub fn build<'source: 'w, 'w, 'd: 'w, ID: Identity + 'd, N, E, B>(
        self,
        app: N,
        source: &'source mailbox::Domain<'d, tcp::Tcp, (), (), ID>,
        binding: B,
        driver: &mut driver::Local<'d>,
        seed: region::Seed<'d, ID::Path>,
    ) -> Result<Started<'source, 'w, 'd, ID, N, E>, Failure<'d, ID>>
    where
        E: env::Spec<Transport = tcp::Tcp>,
        E::Wire: wire::Spec + 'd,
        N: app::Owned<'w, 'd, E::Wire, ID, Continuation = resume::Complete>,
        B: change::Prepare<'w, 'd, ID, E::Wire>,
    {
        let target = attempt::StreamTarget::new(&self.address, tcp::Tcp::options(self.stream));
        let slot = source.try_reserve().map_err(Failure::Attempt)?;
        let attempt = slot.start((), target);
        let engine = engine::Machine::prepare(
            binding,
            ((), failures::Root, app),
            source,
            side::Disabled,
            (
                side::Capacities::standard(Capacity::fixed::<1>()),
                Config::default(),
                None,
            ),
            lease::Claim::new(seed.split().1).0,
            driver,
        )
        .map_err(Failure::Engine)?;
        Ok((engine, attempt))
    }
}

pub struct Mailbox<O, C = u64, ID: Identity = KeyTag<0>> {
    capacity: capacity::Count,
    outcome: marker::PhantomData<fn(C) -> (O, ID)>,
}

impl<O, C, ID: Identity> Mailbox<O, C, ID> {
    pub const fn new(capacity: capacity::Count) -> Self {
        Self {
            capacity,
            outcome: marker::PhantomData,
        }
    }
}

impl<O, C, ID: Identity> settings::Resource for Mailbox<O, C, ID> {
    type Domains = ();

    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        needs.include(claim::Claim::new(settings::Routes::singleton::<ID>()))
    }
}

impl<O, C, ID: Identity> storage::Plan for Mailbox<O, C, ID> {
    type Output<'p, 'd>
        = mailbox::Domain<'d, tcp::Tcp, C, O, ID>
    where
        Self: 'd,
        'd: 'p;
}

impl<O, C, ID: Identity> storage::Create for Mailbox<O, C, ID> {
    type Error = creation::Error;

    fn try_build<'p, 'd>(
        self,
        _: storage::Context<'_, 'd>,
    ) -> Result<Self::Output<'p, 'd>, Self::Error>
    where
        Self: 'd,
        'd: 'p,
    {
        mailbox::Domain::try_new(self.capacity)
    }
}

pub struct Observe<'a, F> {
    pub invoke: F,
    pub trace: &'a Trace,
}

type Receipt<'a, 'source, 'd, C, O, ID = KeyTag<0>> =
    attempt::Completion<'a, 'd, ID, &'source mailbox::Domain<'d, tcp::Tcp, C, O, ID>>;

type Key = (route::Id, Parts);

#[derive(Debug, PartialEq, Eq)]
pub enum Settlement {
    Queue(slab::Vacancy),
    Index { key: Key, len: usize },
    Busy(Key),
    Vacant(Key),
    Pending { key: Key, current: Key },
    Settled { key: Key, current: Key },
}

impl<ID: Identity> From<mailbox::Error<'_, ID>> for Settlement {
    fn from(cause: mailbox::Error<'_, ID>) -> Self {
        let parts =
            |id: attempt::Id<'_, ID>| (ID::ID, Parts::new(id.index().get(), id.generation()));
        match cause {
            mailbox::Error::Queue(cause) => Self::Queue(cause),
            mailbox::Error::Index { key, len } => Self::Index {
                key: parts(key),
                len,
            },
            mailbox::Error::Slot(cause) => match cause {
                mailbox::Conflict::Busy(key) => Self::Busy(parts(key)),
                mailbox::Conflict::Vacant(key) => Self::Vacant(parts(key)),
                mailbox::Conflict::Pending { key, current } => Self::Pending {
                    key: parts(key),
                    current: parts(current),
                },
                mailbox::Conflict::Settled { key, current } => Self::Settled {
                    key: parts(key),
                    current: parts(current),
                },
            },
        }
    }
}

pub(crate) fn settle<'d, C, ID: Identity, E: From<Settlement>, const N: usize>(
    receipt: Receipt<'_, '_, 'd, C, (), ID>,
    events: &observe::Trace<E, N>,
) {
    match receipt.try_settle(()) {
        Ok((_, Some(waiter))) => waiter.wake(),
        Ok((_, None)) => {}
        Err((cause, ())) => events.record(Settlement::from(cause).into()),
    }
}

pub(crate) fn prepare<'source: 'w, 'w, 'd: 'w, C, O, N>(
    source: &'source mailbox::Domain<'d, tcp::Tcp, C, O>,
    app: N,
    capacity: Capacity,
    driver: &mut driver::Local<'d>,
    seed: region::Seed<'d, crate::common::Path>,
) -> Result<Client<'source, 'w, 'd, KeyTag<0>, N, C, O>, creation::Error>
where
    N: app::Owned<'w, 'd, wire::Identity, Continuation = resume::Complete>,
{
    engine::Machine::prepare(
        wire::Identity,
        ((), failures::Root, app),
        source,
        side::Disabled,
        (
            side::Capacities::standard(capacity),
            Config::default(),
            None,
        ),
        lease::Claim::new(seed.split().1).0,
        driver,
    )
}

impl<'test, F> Observe<'test, F> {
    pub fn prepare<'source: 'w, 'w, 'd: 'w, C, O>(
        source: &'source mailbox::Domain<'d, tcp::Tcp, C, O>,
        trace: &'test Trace,
        invoke: F,
        driver: &mut driver::Local<'d>,
        seed: region::Seed<'d, crate::common::Path>,
    ) -> Result<Client<'source, 'w, 'd, KeyTag<0>, Self, C, O>, creation::Error>
    where
        Self: 'w,
        F: for<'receipt> FnMut(Receipt<'receipt, 'source, 'd, C, O>),
    {
        prepare(
            source,
            Self { invoke, trace },
            Capacity::fixed::<1>(),
            driver,
            seed,
        )
    }
}

impl<'w, 'd: 'w, F> app::Application<'w, 'd, wire::Identity> for Observe<'_, F> {
    type ConnState = ();
    type Continuation = resume::Complete;
    type Connect = connect::Full;
    type Failure = failure::Observed;
    type Send = Shared;
    type Requests = request::Disabled;

    fn io_fail(
        &mut self,
        cause: dope_core::Errno,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: &impl close::Request,
        _: &mut driver::Local<'d>,
    ) {
        self.trace
            .audit
            .faults
            .record(client::Error::Receive(cause));
    }

    fn disconnect(
        &mut self,
        _: conn::Retired<'d, KeyTag<0>, Self>,
        _: slot::Occupied<'_, impl AsMut<Self::ConnState>>,
        _: &close::Reason,
        _: &mut Option<conn::Transmit>,
        _: &mut driver::Local<'d>,
    ) {
        self.trace.drained.set(self.trace.drained.get() + 1);
    }
}

impl<'w, 'd: 'w, F> app::Owned<'w, 'd, wire::Identity> for Observe<'_, F> {
    const RETENTION: limits::Retention = limits::Retention::NONE;

    fn chunk(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        chunk: Chunk<'w, 'd, wire::Identity, crate::common::Open>,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> Result<(), receive::Failure> {
        drop(chunk);
        Ok(())
    }
}

impl<'source, 'w, 'd: 'w, C, O, F>
    app::Connected<'w, 'd, wire::Identity, KeyTag<0>, &'source mailbox::Domain<'d, tcp::Tcp, C, O>>
    for Observe<'_, F>
{
    fn connect(
        &mut self,
        _: conn::Activation<'_, 'd, KeyTag<0>, &'source mailbox::Domain<'d, tcp::Tcp, C, O>>,
        _: &mut (),
        _: &conn::Closing,
        _: Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        self.trace.connected.set(self.trace.connected.get() + 1);
    }
}

impl<'source, 'w, 'd: 'w, C, O, F>
    app::Exhausted<'w, 'd, wire::Identity, KeyTag<0>, &'source mailbox::Domain<'d, tcp::Tcp, C, O>>
    for Observe<'_, F>
{
    fn exhaust(
        &mut self,
        _: Receipt<'_, 'source, 'd, C, O>,
        cause: open::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        self.trace
            .audit
            .faults
            .record(client::Error::Exhaust(cause));
    }
}

impl<'source, 'w, 'd: 'w, C, O, F>
    app::Failed<'w, 'd, wire::Identity, KeyTag<0>, &'source mailbox::Domain<'d, tcp::Tcp, C, O>>
    for Observe<'_, F>
where
    F: for<'receipt> FnMut(Receipt<'receipt, 'source, 'd, C, O>),
{
    fn failed(
        &mut self,
        receipt: Receipt<'_, 'source, 'd, C, O>,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        self.trace.failed.record(cause);
        (self.invoke)(receipt);
    }
}
