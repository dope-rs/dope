use std::marker::PhantomData;
use std::{convert, mem::MaybeUninit, pin::Pin, rc::Rc};

use dope_core::driver::{self, Seed, route};
use dope_manifold::{
    app::receive::{self, Failure, Outcome},
    network::{
        conn::{
            Stated,
            egress::{self, exec::Fallible},
        },
        listener::{
            conn::{self, write::error},
            handler::{self, events, failures},
            native,
        },
        wire::Identity,
    },
};
use dope_net::link::egress::{Charge, ResidentSize, data, load};
use dope_test::{
    alloc::Tracker,
    harness::{
        observe::Trace,
        signals::{Gate, Progress as _},
    },
};
use o3::{
    buffer::{
        Residency,
        bytes::TryRetain,
        storage,
        write::{self, Sink as _, consume},
    },
    mem::slot,
};

use crate::common::manifold::listener::pipeline::prefix::Admission;

pub mod apps;

pub const RESPONSE: &[u8] = b"associated-egress";

fn header(mut prefix: write::raw::Slice<'_, &mut usize>, byte: u8) -> Result<(), consume::Error> {
    assert_eq!(prefix.len(), 0);
    {
        let mut stage = prefix.try_stage(2)?;
        stage.body().write_slice(b"xx")?;
    }
    assert_eq!(prefix.len(), 0);
    prefix.write_byte(byte)?;
    assert_eq!(prefix.len(), 1);
    Ok(())
}

pub struct Release<B> {
    bytes: B,
    gate: Gate,
}
impl<B: AsRef<[u8]>> AsRef<[u8]> for Release<B> {
    fn as_ref(&self) -> &[u8] {
        self.bytes.as_ref()
    }
}
impl<B: Residency> Residency for Release<B> {
    fn resident(&self) -> usize {
        self.bytes.resident()
    }
}
unsafe impl<'d, B: data::raw::Contiguous<'d>> data::raw::Contiguous<'d> for Release<B> {}

impl<B> Drop for Release<B> {
    fn drop(&mut self) {
        self.gate.hit();
    }
}

pub struct App<'body, N> {
    pub(crate) response: &'body [u8],
    pub(crate) admitted: Gate,
    pub(crate) closed: Gate,
    pub(crate) released: Gate,
    pub(crate) returned: Gate,
    pub(crate) retired: Gate,
    pub(crate) abort: bool,
    pub(crate) events: Rc<Trace<Event, 16>>,
    pub(crate) _native: PhantomData<fn() -> N>,
}

pub enum Event {
    Chunk(usize, Vec<u8>),
    Invalid(load::Error),
    Admitted(Admission, (usize, usize), usize, usize),
    Released(usize, Vec<u8>, u32, handler::Disposition),
    Retired(usize, u32, u32),
    Storage(storage::AllocError),
    Output(error::Admission),
    Measured(Charge, Result<(), egress::Failure>),
    Published(Result<(), egress::Failure>),
    Stored(usize, u32, egress::Pending),
    Header(consume::Error),
    Resident(Option<ResidentSize>),
    Written(Option<usize>, (usize, usize)),
    Deferred {
        body: Option<Option<usize>>,
        called: bool,
        result: Result<(), error::Admission>,
    },
    Activated {
        body: Option<Option<usize>>,
        result: Result<(), error::Admission>,
    },
}

impl<'body: 'd, 'w, 'd: 'w, ID: route::Identity, N: native::Policy> handler::Application<'w, 'd, ID>
    for App<'body, N>
{
    type Conn = ();
    type Build = convert::Infallible;
    type Wire = Identity;
    type Native = N;
    type WireFailure = failures::Close;
    type Activity = ();
    type Closing = events::Enabled;
    type Egress = Release<&'body [u8]>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Delivery<receive::Borrowed, false, false>;
    type Peer = ();

    fn released(
        self: Pin<&mut Self>,
        conn: conn::Id<'d, ID>,
        egress: slot::Occupied<'_, Self::Egress>,
        _: (),
        cause: handler::Disposition,
    ) {
        let body = &*egress;
        let this = self.get_mut();
        this.events.record(Event::Released(
            conn.index().into_usize(),
            body.as_ref().to_vec(),
            body.gate.hits(),
            cause,
        ));
        this.returned.hit();
    }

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
        self.events.record(Event::Chunk(
            conn.id().index().into_usize(),
            chunk.as_ref().to_vec(),
        ));
        let released = self.as_ref().get_ref().released.clone();
        let abort = self.as_ref().get_ref().abort;
        if !abort {
            conn.close_after(Stated::Handler);
        }
        let payload = Release {
            bytes: self.response,
            gate: released,
        };
        let before = conn.work().remaining();
        let payload = match egress::NonEmpty::try_new(payload) {
            Ok(payload) => payload,
            Err(error) => {
                self.events.record(Event::Invalid(error.into_parts().1));
                return Outcome::Failed(Failure::Contract);
            }
        };
        let mut place = MaybeUninit::uninit();
        let payload = slot::Vacant::new(&mut place).insert((payload, ()));
        let (admitted, alloc) = Tracker::usage(|| conn.try_send(payload, driver));
        self.events.record(Event::Admitted(
            admitted.into(),
            alloc,
            before,
            conn.work().remaining(),
        ));
        self.admitted.hit();
        if abort {
            Outcome::Failed(Failure::Contract)
        } else {
            Outcome::Continue
        }
    }
}

impl<'body: 'd, 'w, 'd: 'w, ID: route::Identity, N: native::Policy>
    events::Closing<'w, 'd, ID, Self> for App<'body, N>
{
    fn closing(self: Pin<&mut Self>, _: &mut (), end: events::End<'_, 'd, ID>) {
        match end {
            events::End::Closing { .. } => {
                self.get_mut().closed.hit();
            }
            events::End::Retired(conn) => {
                let this = self.get_mut();
                this.events.record(Event::Retired(
                    conn.id().index().into_usize(),
                    this.released.hits(),
                    this.returned.hits(),
                ));
                this.retired.hit();
            }
        }
    }
}
