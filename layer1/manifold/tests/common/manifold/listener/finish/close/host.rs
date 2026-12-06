use dope_manifold::network::conn::egress::exec::Fallible;
use o3::buffer::storage;
use std::net::IpAddr;
use std::{cell::Cell, convert::Infallible, pin::Pin, rc::Rc};

use dope_core::control;
use dope_core::{
    driver::Seed,
    driver::{self, route::KeyTag},
};
use dope_manifold::network::wire::Identity;
use dope_manifold::{
    app::{env::Bundle, receive},
    network::listener::{
        self, conn,
        handler::{self, events, failures},
    },
    timing::Throughput,
};
use dope_net::tcp::Tcp;
use dope_test::harness::signals::Gate;
use o3::buffer::{bytes::TryRetain, resident};

pub struct App<'d> {
    pub(crate) id: Rc<Cell<Option<conn::Id<'d, KeyTag<0>>>>>,
    pub(crate) accepted: Gate,
    pub(crate) received: Gate,
    pub(crate) closed: Gate,
}

impl<'w, 'd: 'w> handler::Application<'w, 'd, KeyTag<0>> for App<'d> {
    type Conn = ();
    type Build = Infallible;
    type Wire = Identity;
    type WireFailure = failures::Close;
    type Activity = ();
    type Closing = events::Enabled;
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Borrowed;

    fn connection(self: Pin<&Self>, _: &Seed, _: Option<&IpAddr>) -> Result<(), Infallible> {
        Ok(())
    }

    fn accept(
        self: Pin<&mut Self>,
        _: &mut (),
        conn: conn::Ctx<
            '_,
            'w,
            'd,
            KeyTag<0>,
            Identity,
            storage::Shared<resident::State<'d>>,
            (),
            Fallible,
        >,
    ) -> receive::Outcome {
        self.id.set(Some(conn.id()));
        self.accepted.hit();
        receive::Outcome::Continue
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut (),
        conn: conn::Ctx<
            '_,
            'w,
            'd,
            KeyTag<0>,
            Identity,
            storage::Shared<resident::State<'d>>,
            (),
            Fallible,
        >,
        _: R,
        _: &mut driver::Local<'d>,
    ) -> receive::Outcome
    where
        'w: 'call,
    {
        assert!(
            !conn.control().is_closing(),
            "stale close marked current connection draining"
        );
        self.received.hit();
        receive::Outcome::Continue
    }
}

impl<'w, 'd: 'w> events::Closing<'w, 'd, KeyTag<0>, Self> for App<'d> {
    fn closing(self: Pin<&mut Self>, _: &mut (), end: events::End<'_, 'd, KeyTag<0>>) {
        if let events::End::Closing(_) = end {
            self.closed.hit();
        }
    }
}

#[pin_project::pin_project]
#[derive(dope_gen::Application)]
#[dispatcher(core = ::dope_core, driver = 'd)]
#[coordinate]
pub struct Host<'watch, 'd: 'watch> {
    #[pin]
    #[app(control)]
    pub(crate) listener:
        listener::Listener<'watch, 'd, 'd, KeyTag<0>, App<'d>, Bundle<Tcp, Identity, Throughput>>,
    #[dispatcher(state)]
    pub(crate) id: Rc<Cell<Option<conn::Id<'d, KeyTag<0>>>>>,
    #[dispatcher(state)]
    pub(crate) checked: Option<(Rc<Cell<bool>>, Gate)>,
}

impl<'watch, 'd> Host<'watch, 'd> {
    fn coordinate(mut this: host_coord::Fields<'_, 'watch, 'd>) -> control::Flow {
        if let Some(id) = this.id.take() {
            if let Some((matched, checked)) = this.checked.as_ref() {
                matched.set(this.listener.conn_mut(id).is_some());
                checked.hit();
            }
            this.listener.close_after(id);
        }
        control::Flow::Idle
    }
}
