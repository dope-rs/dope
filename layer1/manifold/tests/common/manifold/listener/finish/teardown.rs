//! Listener teardown and retained-credit integration coverage.

use dope_core::driver::receive::Target;
use {
    dope_core::driver::{
        self, Seed,
        route::{self, table::conn::Capacity},
        settings::{
            self,
            claim::{Claim, Needs},
            demands::{Accept, Files},
            errors,
        },
    },
    dope_manifold::{
        app::receive::{Delivery, Outcome, Retained, limits},
        network::{
            conn::egress::exec,
            listener::handler::{Application, failures},
            wire::{
                self, Identity, failure, open,
                receive::{self, Chunk, eof, mode, publish},
                terminal,
            },
        },
        timing::Throughput,
    },
    dope_test::harness::signals::LocalGateRef,
    o3::buffer::{bytes::TryRetain, resident, storage},
    std::{cell::Cell, convert, option, pin::Pin},
};

pub struct Teardown;

pub struct Recv;

impl receive::Policy<Teardown> for Recv {
    type Batch<'a>
        = option::IntoIter<&'a [u8]>
    where
        Teardown: 'a;
    type Cursor<'w, 'd>
        = crate::common::Shared<'d>
    where
        Teardown: 'w,
        'd: 'w;
    type Native<'w, 'd>
        = Chunk<'w, 'd, Teardown, crate::common::Open, mode::Disabled>
    where
        Teardown: 'w,
        'd: 'w;
    type Eof = eof::Clean;
    type Reserve = ();
    type Credit = mode::Enabled;
    type Discard = mode::Enabled;
    type Publication = publish::Raw;

    fn process<'a, 'input, 'w, 'd, ID: route::Identity + 'w>(
        _: &'a mut Identity,
        bytes: &'input mut [u8],
        _: terminal::Both<'_, 'd, terminal::Error<'w, Teardown>, impl Target<'d>>,
    ) -> Self::Batch<'input>
    where
        Teardown: 'w,
        'd: 'w,
        'w: 'a + 'input,
    {
        Some(&*bytes).into_iter()
    }

    fn read_lease<'a, 'w, 'd, ID: route::Identity + 'w>(
        _: &'a mut Identity,
        bytes: crate::common::Received<'d>,
        _: terminal::Both<'_, 'd, terminal::Error<'w, Teardown>, impl Target<'d>>,
    ) -> Option<Self::Native<'w, 'd>>
    where
        Teardown: 'w,
        'd: 'w,
        'w: 'a,
    {
        Some(Chunk::from_raw(bytes.into()))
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
}

pub struct App<'w, 'd: 'w, W: wire::Spec + 'w = Teardown> {
    pub(crate) held: Cell<[Option<Chunk<'w, 'd, W, crate::common::Open>>; 2]>,
    pub(crate) accepted: LocalGateRef<'w>,
    pub(crate) observed: LocalGateRef<'w>,
}

impl<
    'w,
    'd,
    ID: route::Identity,
    W: wire::Spec<OpenFailure = failure::Never, TerminalFailure = failure::Never> + 'd,
> Application<'w, 'd, ID> for App<'w, 'd, W>
{
    type Conn = ();
    type Build = convert::Infallible;
    type Wire = W;
    type Native = crate::common::Fixed;
    type WireFailure = failures::Close;
    type Activity = ();
    type Closing = ();
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = exec::Fallible;
    type Input = Delivery<Retained, false, false>;
    type Peer = ();

    fn connection(self: Pin<&Self>, _: &Seed, (): (), _: &()) -> Result<Self::Conn, Self::Build> {
        Ok(())
    }

    fn accept(
        self: Pin<&mut Self>,
        _: &mut Self::Conn,
        _: crate::common::Context<'_, 'w, 'd, ID, Self>,
    ) -> Outcome {
        self.accepted.hit();
        Outcome::Continue
    }

    const RETENTION: limits::Retention = limits::Retention::new(1, 0);

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut Self::Conn,
        _: crate::common::Context<'_, 'w, 'd, ID, Self>,
        chunk: Chunk<'w, 'd, W, crate::common::Open>,
        _: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        let this = self.as_ref().get_ref();
        let mut held = this.held.take();
        assert!(
            match held.iter_mut().find(|slot| slot.is_none()) {
                Some(slot) => {
                    *slot = Some(chunk);
                    true
                }
                None => false,
            },
            "two receive owners"
        );
        this.held.set(held);
        this.observed.hit();
        Outcome::Continue
    }
}

impl Teardown {
    pub fn try_config(capacity: Capacity) -> Result<settings::Config, errors::Claim> {
        let accept = Accept::from(capacity);
        let claim = Claim::new(settings::Routes::EMPTY).files(Files::accept(accept));
        Needs::new().include(claim)?.resolve::<Throughput>()
    }
}
