//! Listener teardown and retained-credit integration coverage.

use o3::buffer::storage;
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
use dope_manifold::network::wire;
use dope_manifold::network::wire::receive::{Chunk, eof, mode, reserve};
use dope_manifold::network::wire::{Identity, failure, open, receive, terminal};
use dope_manifold::{
    app::receive::{Outcome, Owned, limits},
    network::listener::{
        conn,
        handler::{Application, failures},
    },
    timing::Throughput,
};
use dope_test::harness::signals::LocalGateRef;
use o3::buffer::resident;
use wire::receive::reserve::Completion as _;

pub struct Teardown;

pub struct Recv;

impl receive::Policy<Teardown> for Recv {
    type Batch<'a>
        = std::option::IntoIter<&'a [u8]>
    where
        Teardown: 'a;
    type Cursor<'w, 'd>
        = recv::Shared<'d>
    where
        Teardown: 'w,
        'd: 'w;
    type Native<'w, 'd>
        = Chunk<'w, 'd, Teardown, mode::Disabled>
    where
        Teardown: 'w,
        'd: 'w;
    type Eof = eof::Clean;
    type Reserve = reserve::Direct;
    type Credit = mode::Enabled;
    type Discard = mode::Enabled;
    type Publication = receive::publication::Raw;

    fn process<'a, 'input, 'w, 'd, ID: route::Identity + 'w>(
        txn: reserve::Guard<ID, Teardown>,
        bytes: &'input mut [u8],
        end: terminal::Both<'_, 'd, terminal::Error<'w, Teardown>>,
    ) -> Self::Batch<'input>
    where
        Teardown: 'w,
        'd: 'w,
        'w: 'a + 'input,
    {
        let output = Some(&*bytes).into_iter();
        txn.complete();
        drop(end);
        output
    }

    fn read_lease<'a, 'w, 'd, ID: route::Identity + 'w>(
        txn: reserve::Guard<ID, Teardown>,
        bytes: recv::Lease<'d>,
        end: terminal::Both<'_, 'd, terminal::Error<'w, Teardown>>,
    ) -> Option<Self::Native<'w, 'd>>
    where
        Teardown: 'w,
        'd: 'w,
        'w: 'a,
    {
        let output = Some(Chunk::from_raw(bytes.into_shared()));
        txn.complete();
        drop(end);
        output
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
    type Reclaim = wire::send::reclaim::OnComplete;
}

pub struct App<'w, 'd: 'w, W: wire::Spec + 'w = Teardown> {
    pub(crate) held: Cell<[Option<Chunk<'w, 'd, W>>; 2]>,
    pub(crate) accepted: LocalGateRef<'w>,
    pub(crate) observed: LocalGateRef<'w>,
}

impl<
    'w,
    'd: 'w,
    ID: route::Identity,
    W: wire::Spec<OpenFailure = failure::Never, TerminalFailure = failure::Never> + 'd,
> Application<'w, 'd, ID> for App<'w, 'd, W>
{
    type Conn = ();
    type Build = convert::Infallible;
    type Wire = W;
    type WireFailure = failures::Close;
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = dope_manifold::network::connection::egress::exec::Fallible;
    type Input = Owned;

    fn build_failed(self: Pin<&mut Self>, cause: Self::Build) {
        match cause {}
    }

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<Self::Conn, Self::Build> {
        Ok(())
    }

    fn accept(
        self: Pin<&mut Self>,
        _: &mut Self::Conn,
        _: conn::Ctx<'_, 'w, 'd, ID, W, Self::Egress, (), Self::EgressMode>,
    ) -> Outcome {
        self.accepted.hit();
        Outcome::Continue
    }

    const RETENTION: limits::Retention = limits::Retention::new(1, 0);

    fn receive<'call, R: o3::buffer::bytes::TryRetain>(
        self: Pin<&mut Self>,
        _: &mut Self::Conn,
        _: conn::Ctx<'_, 'w, 'd, ID, W, Self::Egress, (), Self::EgressMode>,
        chunk: Chunk<'w, 'd, W>,
        _: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        let this = self.as_ref().get_ref();
        let mut held = this.held.take();
        let vacant = held
            .iter_mut()
            .find(|slot| slot.is_none())
            .expect("two receive owners");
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
