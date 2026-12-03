use o3::buffer::storage;
use dope_manifold::network::conn::egress::exec::Fallible;
use o3::buffer::write::Sink as _;
use std::{convert, pin::Pin};

use dope_core::{
    driver::{self, route},
    driver::Seed,
};
use dope_manifold::{
    app::{receive, receive::Outcome},
    network::listener::{
        conn::{self, write},
        handler::{Application, failures},
    },
};
use dope_manifold::network::wire::Identity;
use dope_test::harness::signals::Gate;
use o3::buffer::{bytes::TryRetain, resident};

pub struct Drain {
    pub(crate) payload: Vec<u8>,
    pub(crate) gate: Gate,
}

impl<'w, 'd: 'w, ID: route::Identity> Application<'w, 'd, ID> for Drain {
    type Build = convert::Infallible;
    type Conn = ();
    type Wire = Identity;
    type WireFailure = failures::Close;
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Borrowed;

    fn build_failed(self: Pin<&mut Self>, cause: Self::Build) {
        match cause {}
    }

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<Self::Conn, Self::Build> {
        Ok(())
    }

    fn close(self: Pin<&mut Self>, _: &mut (),
 _: conn::Id<'d, ID>) {
        self.as_ref().get_ref().gate.hit();
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut (),
        mut conn: conn::Ctx<'_, 'w, 'd, ID, Identity, storage::Shared<resident::State<'d>>, (), Fallible>,
        chunk: R,
        driver: &mut driver::Local<'d>,
    ) -> Outcome
    where 'w: 'call {
        assert!(!chunk.as_ref().is_empty());
        let payload = &self.as_ref().get_ref().payload;
        let mut output_slot = std::mem::MaybeUninit::uninit();
        let mut output = write::raw::Output::try_prefix(&mut conn, driver, &mut output_slot).expect("prefix admission");
        output.get_mut().header().write_slice(payload).unwrap();
        write::raw::Output::finish(output, write::End::Close);
        Outcome::Continue
    }
}
