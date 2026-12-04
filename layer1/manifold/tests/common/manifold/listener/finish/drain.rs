use std::net::IpAddr;
use {
    dope_core::driver::{self, Seed, route},
    dope_manifold::{
        app::receive::{self, Outcome},
        network::{
            conn::egress::exec::Fallible,
            listener::{
                conn::{self, write},
                handler::{Application, events, failures},
            },
            wire::Identity,
        },
    },
    dope_test::harness::signals::Gate,
    o3::buffer::{bytes::TryRetain, resident, storage, write::Sink as _},
    std::{convert, mem::MaybeUninit, pin::Pin},
};

pub struct Drain {
    pub(crate) payload: Vec<u8>,
    pub(crate) gate: Gate,
}

impl<'w, 'd: 'w, ID: route::Identity> Application<'w, 'd, ID> for Drain {
    type Build = convert::Infallible;
    type Conn = ();
    type Wire = Identity;
    type WireFailure = failures::Close;
    type Activity = ();
    type Closing = events::Enabled;
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Borrowed;

    fn connection(
        self: Pin<&Self>,
        _: &Seed,
        _: Option<&IpAddr>,
    ) -> Result<Self::Conn, Self::Build> {
        Ok(())
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut (),
        mut conn: conn::Ctx<
            '_,
            'w,
            'd,
            ID,
            Identity,
            storage::Shared<resident::State<'d>>,
            (),
            Fallible,
        >,
        chunk: R,
        driver: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        assert!(!chunk.as_ref().is_empty());
        let payload = &self.as_ref().get_ref().payload;
        let mut slot = MaybeUninit::uninit();
        assert!(
            match write::raw::Output::try_prefix(&mut conn, driver, &mut slot) {
                Ok(mut output) => {
                    assert!(output.get_mut().header().write_slice(payload).is_ok());
                    write::raw::Output::finish(output, write::End::Close);
                    true
                }
                Err(_) => false,
            },
            "prefix admission"
        );
        Outcome::Continue
    }
}

impl<'w, 'd: 'w, ID: route::Identity> events::Closing<'w, 'd, ID, Self> for Drain {
    fn closing(self: Pin<&mut Self>, _: &mut (), end: events::End<'_, 'd, ID>) {
        if let events::End::Closing(_) = end {
            self.as_ref().get_ref().gate.hit();
        }
    }
}
