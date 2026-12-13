use crate::common::manifold::listener::try_reply;
use {
    dope_core::driver::{self, Seed, route},
    dope_manifold::{
        app::receive::{self, Outcome},
        network::{
            conn::egress::exec::Fallible,
            listener::{
                conn::write,
                handler::{Application, events, failures},
            },
            wire::Identity,
        },
    },
    dope_test::harness::signals::Gate,
    o3::buffer::{bytes::TryRetain, resident, storage},
    std::{convert, pin::Pin},
};

pub struct Drain<'a> {
    pub(crate) payload: &'a [u8],
    pub(crate) gate: Gate,
}

impl<'w, 'd: 'w, ID: route::Identity> Application<'w, 'd, ID> for Drain<'_> {
    type Build = convert::Infallible;
    type Conn = ();
    type Wire = Identity;
    type Native = crate::common::Fixed;
    type WireFailure = failures::Close;
    type Activity = ();
    type Closing = events::Enabled;
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Delivery<receive::Borrowed, false, false>;
    type Peer = ();

    fn connection(self: Pin<&Self>, _: &Seed, (): (), _: &()) -> Result<Self::Conn, Self::Build> {
        Ok(())
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut (),
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
        chunk: R,
        driver: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        assert!(!chunk.as_ref().is_empty());
        let result = try_reply(&mut conn, driver, self.payload, write::End::Close);
        assert!(result.is_ok(), "{result:?}");
        Outcome::Continue
    }
}

impl<'w, 'd: 'w, ID: route::Identity> events::Closing<'w, 'd, ID, Self> for Drain<'_> {
    fn closing(self: Pin<&mut Self>, _: &mut (), end: events::End<'_, 'd, ID>) {
        if let events::End::Closing { .. } = end {
            self.as_ref().get_ref().gate.hit();
        }
    }
}
