//! Listener teardown and retained-credit integration coverage.

use std::net::IpAddr;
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
        app::receive::{Outcome, Owned, limits},
        network::{
            conn::egress::exec,
            listener::{
                conn,
                handler::{Application, failures},
            },
            wire::{
                self, Identity, failure, open,
                receive::{self, Chunk, eof, mode, publish, reserve},
                send::reclaim,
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
        = Chunk<'w, 'd, Teardown, mode::Disabled>
    where
        Teardown: 'w,
        'd: 'w;
    type Eof = eof::Clean;
    type Reserve = reserve::Direct;
    type Credit = mode::Enabled;
    type Discard = mode::Enabled;
    type Publication = publish::Raw;

    fn process<'a, 'input, 'w, 'd, ID: route::Identity + 'w>(
        (): (),
        bytes: &'input mut [u8],
        end: terminal::Both<'_, 'd, terminal::Error<'w, Teardown>>,
    ) -> Self::Batch<'input>
    where
        Teardown: 'w,
        'd: 'w,
        'w: 'a + 'input,
    {
        let output = Some(&*bytes).into_iter();
        drop(end);
        output
    }

    fn read_lease<'a, 'w, 'd, ID: route::Identity + 'w>(
        (): (),
        bytes: crate::common::Received<'d>,
        end: terminal::Both<'_, 'd, terminal::Error<'w, Teardown>>,
    ) -> Option<Self::Native<'w, 'd>>
    where
        Teardown: 'w,
        'd: 'w,
        'w: 'a,
    {
        let output = Some(Chunk::from_raw(bytes.into()));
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
    type Reclaim = reclaim::OnComplete;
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
    type Activity = ();
    type Closing = ();
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = exec::Fallible;
    type Input = Owned;

    fn connection(
        self: Pin<&Self>,
        _: &Seed,
        _: Option<&IpAddr>,
    ) -> Result<Self::Conn, Self::Build> {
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

    fn receive<'call, R: TryRetain>(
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
