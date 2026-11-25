//! Listener teardown and retained-credit integration coverage.

use std::{cell::Cell, convert, pin::Pin};

use dope_core::{
    driver::{
        self, route,
        route::table::conn::Capacity,
        settings,
        settings::{
            claim::{Claim, Needs},
            demands::{Accept, Files},
            errors,
        },
    },
    io::recv,
    random::Seed,
};
use dope_manifold::{
    app::receive::{Outcome, Owned, limits},
    network::listener::{
        conn,
        handler::{self, Application, failures, retire, send},
    },
    timing::Throughput,
};
use dope_manifold::network::{connection::pool::recv::input, wire};
use dope_test::harness::signals::LocalGateRef;
use dope_manifold::network::wire::{Identity, failure, open, receive, terminal};
use dope_manifold::network::wire::receive::{Chunk, batch, eof, mode, reserve};
use dope_manifold::network::wire::send::Direct;
use o3::buffer::resident;
use wire::receive::reserve::Completion as _;

pub struct Teardown;

pub struct Recv;

impl receive::Policy<Teardown> for Recv {
    type Batch<'a>
        = batch::One<&'a [u8]>
    where
        Teardown: 'a;
    type Cursor<'w, 'd>
        = recv::Shared<'d>
    where
        Teardown: 'w,
        'd: 'w;
    type Eof = eof::Clean;
    type Reserve = reserve::Direct;
    type Credit = mode::Enabled;
    type Discard = mode::Enabled;
    type Publication = receive::publication::Raw;

    fn process<'id, 'a, 'input, 'w, 'd, ID: route::Identity + 'w>(
        txn: reserve::Guard<ID, Teardown>,
        bytes: &'input mut [u8],
        capacity: batch::Grant<'id, 'd, Teardown>,
        end: terminal::Both<'_, terminal::Error<'w, Teardown>>,
    ) -> terminal::Processed<batch::Produced<'id, Self::Batch<'input>>>
    where
        Teardown: 'w,
        'd: 'w,
        'w: 'a + 'input,
    {
        let output = capacity.one(&*bytes);
        txn.complete();
        end.output(output)
    }

    fn read_lease<'a, 'w, 'd, ID: route::Identity + 'w>(
        txn: reserve::Guard<ID, Teardown>,
        bytes: recv::Lease<'d>,
        end: terminal::Both<'_, terminal::Error<'w, Teardown>>,
    ) -> terminal::Processed<Option<Self::Cursor<'w, 'd>>>
    where
        Teardown: 'w,
        'd: 'w,
        'w: 'a,
    {
        let output = Some(bytes.into_shared());
        txn.complete();
        end.output(output)
    }
}

impl<'w, 'd: 'w, ID: route::Identity + 'w> open::Runtime<'w, 'd, Teardown, ID> for Teardown {
    fn try_open(&mut self) -> Result<Option<(Identity, ())>, open::Error<'w, Teardown>> {
        Ok(Some((Identity, ())))
    }
}

impl wire::Spec for Teardown {
    type Connection<'d, ID: route::Identity + 'd>
        = Identity
    where
        Self: 'd;
    type Storage<ID: route::Identity> = ();
    type Binding<'d, ID: route::Identity + 'd>
        = ()
    where
        Self: 'd;
    type Runtime<'w, 'd, ID: route::Identity + 'w>
        = Self
    where
        Self: 'w,
        'd: 'w;
    type SendStorage<'d>
        = ()
    where
        Self: 'd;
    type OpenFailure = failure::Never;
    type TerminalFailure = failure::Never;

    type Bootstrap = Teardown;
    type Receive = Recv;
    type Send = Direct;
}

pub struct App<'w, 'd: 'w, W: wire::Spec + 'w = Teardown> {
    pub(crate) held: Cell<[Option<Chunk<'w, 'd, W>>; 2]>,
    pub(crate) accepted: LocalGateRef<'w>,
    pub(crate) observed: LocalGateRef<'w>,
}

impl<'w, 'd: 'w, ID: route::Identity, W: input::Execution + 'd> Application<'d, ID>
    for App<'w, 'd, W>
{
    type Conn = ();
    type Build = convert::Infallible;
    type Wire = W;
    type WireFailure = failures::Close;
    type Retirement = retire::Close;
    type Egress = resident::Shared<'d>;
    type EgressTag = ();
    type EgressMode = dope_net::link::egress::data::exec::Fallible;
    type Input = Owned;
    type Send = send::Silent;

    fn build_failed(self: Pin<&mut Self>, cause: Self::Build) {
        match cause {}
    }

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<Self::Conn, Self::Build> {
        Ok(())
    }

    fn accept(
        self: Pin<&mut Self>,
        _: &mut Self::Conn,
        _: conn::Ctx<'_, '_, 'd, ID, W, Self::Egress, (), Self::EgressMode>,
    ) -> Outcome {
        self.accepted.hit();
        Outcome::Continue
    }
}

impl<'w, 'd: 'w, ID: route::Identity, W: input::Execution + 'd> handler::Owned<'w, 'd, ID>
    for App<'w, 'd, W>
{
    const RETENTION: limits::Retention = limits::Retention::new(1, 0);

    fn chunk(
        self: Pin<&mut Self>,
        _: &mut Self::Conn,
        _: conn::Ctx<'_, 'w, 'd, ID, W, Self::Egress, (), Self::EgressMode>,
        chunk: Chunk<'w, 'd, W>,
        _: &mut driver::Context<'_, 'd>,
    ) -> Outcome {
        let this = self.as_ref().get_ref();
        let mut held = this.held.take();
        let vacant = held.iter_mut().find(|slot| slot.is_none()).expect("two receive owners");
        *vacant = Some(chunk);
        this.held.set(held);
        this.observed.hit();
        Outcome::Continue
    }
}

pub fn try_config(capacity: Capacity) -> Result<settings::Config, errors::Claim> {
    let accept = Accept::from(capacity);
    let claim = Claim::new(settings::Routes::EMPTY).files(Files::accept(accept));
    Needs::new().include(claim)?.resolve::<Throughput>()
}
