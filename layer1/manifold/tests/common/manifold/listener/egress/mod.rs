use std::marker::PhantomData;
use std::{convert, pin::Pin, rc::Rc};

use dope_core::{
    driver::{self, Seed, route},
    io::transfer,
};
use dope_manifold::{
    app::receive::{self, Failure, Outcome},
    network::{
        conn::{
            Cause, Stated,
            egress::{self, exec},
        },
        listener::{
            conn::{
                self,
                write::{body::Grant, error},
            },
            handler::{self, events, failures},
            native,
        },
        wire::Identity,
    },
};
use dope_net::link::egress::Charge;
use dope_test::{
    alloc::Tracker,
    harness::{
        observe::Trace,
        signals::{Gate, Progress as _},
    },
};
use o3::{
    buffer::{bytes::TryRetain, storage},
    mem::{self, Rejected, slot},
};

use crate::common::manifold::listener::pipeline::prefix::Admission;

pub mod apps;

pub const RESPONSE: &[u8] = b"associated-egress";

pub struct Release(Gate);

impl Drop for Release {
    fn drop(&mut self) {
        self.0.hit();
    }
}

pub struct App<'body, N, const COUPLED: bool = false, M = exec::Fallible> {
    pub(crate) response: &'body [u8],
    pub(crate) admitted: Gate,
    pub(crate) closed: Gate,
    pub(crate) released: Gate,
    pub(crate) returned: Gate,
    pub(crate) retired: Gate,
    pub(crate) abort: bool,
    pub(crate) events: Rc<Trace<Event, 16>>,
    pub(crate) _native: PhantomData<fn() -> (N, M)>,
}

pub enum Event {
    Chunk(usize, Vec<u8>),
    Invalid(egress::Failure),
    Admitted(Admission, (usize, usize), usize, usize),
    Released(usize, Vec<u8>, u32, handler::Disposition),
    Receive(dope_core::Errno, Cause),
    Retired(usize, u32, u32),
    Storage(storage::AllocError),
    Output(error::Admission),
    Measured(Charge, Result<(), egress::Failure>),
    Published(Result<(), egress::Failure>),
    Stored(usize, u32, egress::Pending),
}

impl<'body: 'd, 'w, 'd: 'w, ID: route::Identity, N: native::Policy, const C: bool, M: exec::Mode>
    handler::Application<'w, 'd, ID> for App<'body, N, C, M>
where
    receive::Delivery<receive::Borrowed, false, C>: receive::Resources,
{
    type Conn = ();
    type Build = convert::Infallible;
    type Wire = Identity;
    type Native = N;
    type WireFailure = failures::Close;
    type Activity = ();
    type Closing = events::Enabled;
    type Egress = storage::Tagged<&'body [u8], Release>;
    type EgressTag = ();
    type EgressMode = M;
    type Input = receive::Delivery<receive::Borrowed, false, C>;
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
            body.tag().0.hits(),
            cause,
        ));
        this.returned.hit();
    }

    fn connection(
        self: Pin<&Self>,
        _: &Seed,
        (): (),
        _: &<Self::Input as receive::Resources>::Authority<'d, ID::Path>,
    ) -> Result<Self::Conn, Self::Build> {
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
        let abort = self.as_ref().get_ref().abort;
        if !abort {
            conn.close_after(Stated::Handler);
        }
        let payload = storage::Tagged::new(self.response, Release(self.released.clone()));
        let before = conn.work().remaining();
        let payload = match egress::NonEmpty::<_, M::Bound>::try_bound(payload) {
            Ok(payload) => payload,
            Err(error) => {
                self.events.record(Event::Invalid(error.into_parts().1));
                return Outcome::Failed(Failure::Contract);
            }
        };
        let mut place = mem::raw::Storage::new(());
        let payload = place.insert((payload, ()));
        let (admitted, alloc) = Tracker::usage(|| {
            let exec::Execution::Bounded(maximum) = M::EXECUTION else {
                return conn.try_send(payload, driver);
            };
            for _ in 0..2 {
                let grant = match Grant::try_new(&mut conn, driver) {
                    Ok(grant) => grant,
                    Err(error) => return Err(Rejected::new(payload, error)),
                };
                let room = grant.room();
                assert_eq!(room.wire().widen().get(), transfer::MAX_BYTES);
                assert_eq!(room.resident().into_raw(), maximum.get());
                let work = grant.work();
                assert_eq!(work.remaining(), before);
                drop(grant);
                assert_eq!(work.remaining(), before);
                assert!(matches!(conn.pending(), egress::Pending::Absent));
            }
            match Grant::try_new(&mut conn, driver) {
                Ok(grant) => grant.try_send(payload),
                Err(error) => Err(Rejected::new(payload, error)),
            }
        });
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

impl<'body: 'd, 'w, 'd: 'w, ID: route::Identity, N: native::Policy, const C: bool, M: exec::Mode>
    events::Closing<'w, 'd, ID, Self> for App<'body, N, C, M>
where
    receive::Delivery<receive::Borrowed, false, C>: receive::Resources,
{
    fn closing(self: Pin<&mut Self>, _: &mut (), end: events::End<'_, 'd, ID>) {
        match end {
            events::End::Closing { .. } => {
                self.get_mut().closed.hit();
            }
            events::End::Retired(conn) => {
                let this = self.get_mut();
                if let Some(conn::Failure::Receive(cause)) = conn.failure() {
                    this.events.record(Event::Receive(*cause, conn.cause()));
                }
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
