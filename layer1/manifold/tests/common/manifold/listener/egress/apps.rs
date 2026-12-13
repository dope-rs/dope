use crate::common::manifold::listener::{finish::teardown::Teardown, observe_end};
use crate::common::{Fixed, scenario::case::Listener};
use dope_manifold::{app::env::Bundle, timing::Throughput};
use dope_net::tcp::Tcp;
use dope_test::{harness::peer::Peer, turn::Reach as _};
use std::mem::MaybeUninit;
use std::{cell::Cell, convert, mem, pin::Pin};

use dope_core::driver::{self, Seed, route};
use dope_manifold::{
    app::receive::{self, Outcome, limits::Retention},
    network::{
        conn::egress::exec,
        listener::{
            conn::{self, write, write::error::Admission},
            handler::{self, events, failures},
        },
        wire::{Identity, receive::Chunk},
    },
};
use dope_net::link::egress::{ResidentSize, data};
use dope_test::{
    alloc::Tracker,
    harness::{
        observe::Trace,
        signals::{Gate, Progress as _},
    },
};
use o3::buffer::{
    bytes::TryRetain,
    resident::{self, bound},
    storage,
    write::Sink as _,
};

use crate::common::manifold::listener::egress::{Event, RESPONSE, Release};

#[derive(Default)]
pub struct Writes {
    pub(crate) closed: Gate,
    pub(crate) retired: Gate,
    pub(crate) entered: Cell<bool>,
    pub(crate) called: Cell<bool>,
}

type Body<'d> = storage::Shared<resident::State<'d>>;

impl Writes {
    pub fn assert_reply(
        setup: Listener,
        app: impl for<'d> handler::Application<
            'd,
            'd,
            route::KeyTag<0>,
            Input = receive::Delivery<receive::Borrowed, false, false>,
            Wire = Identity,
            Native = Fixed,
            Peer = (),
        >,
        gates: &[&Gate],
        expected: &[&[u8]],
    ) {
        let reply =
            setup.run::<Bundle<Tcp, Identity, Throughput>, _, _, _>(app, Identity, |case| {
                Peer::at(case.inspect().local_addr()).exchange(b"request".to_vec(), |peer| {
                    for &gate in gates {
                        case.reach(gate, 1);
                    }
                    let response = peer.finish();
                    for &gate in gates {
                        assert_eq!(gate.hits(), 1);
                    }
                    response
                })
            });
        assert!(
            matches!(&reply, Ok(Ok(Ok(Ok(response))))
                if response.iter().eq(expected.iter().copied().flatten())),
            "{reply:?}"
        );
    }

    fn publish<'w, 'd: 'w, ID: route::Identity, B: bound::Bound>(
        &self,
        body: &mut Option<Body<'d>>,
        conn: &mut conn::Ctx<
            '_,
            'w,
            'd,
            conn::Bundle<'d, ID, Identity, Body<'d>, (), exec::Guaranteed<B>>,
        >,
        driver: &mut driver::Local<'d>,
    ) {
        self.entered.set(true);
        let direct = matches!(B::LIMIT, bound::Limit::Unbounded);
        let result = Tracker::no_alloc(|| {
            if direct {
                for staged in [None, Some(RESPONSE)] {
                    let mut backing = MaybeUninit::uninit();
                    let mut output = write::Turn::try_admit::<false>(conn, driver, &mut backing)?;
                    assert_eq!(output.get_mut().header().write_byte(0xff), Ok(()));
                    match staged {
                        None => mem::forget(output),
                        Some(payload) => mem::forget(write::Turn::stage(output, payload)),
                    }
                }
            }
            let mut backing = MaybeUninit::uninit();
            let mut output = write::Turn::try_admit::<false>(conn, driver, &mut backing)?;
            let mut prefix = output.get_mut().header();
            assert_eq!(prefix.len(), 0);
            assert_eq!(prefix.write_byte(if direct { 0xa5 } else { 0xb5 }), Ok(()));
            assert_eq!(prefix.len(), 1);
            let Some(payload) = body.take() else {
                return Ok::<_, Admission>(false);
            };
            let end = if direct {
                write::End::Close
            } else {
                write::End::Open
            };
            let sent = write::Staged::try_publish(write::Turn::stage(output, payload), (), end);
            assert!(sent.is_ok(), "{sent:?}");
            Ok(true)
        });
        assert!(matches!(result, Ok(true)), "{result:?}");
    }
}

pub struct Direct<'a> {
    pub(crate) seen: &'a Writes,
    pub(crate) body: Cell<Option<storage::Shared>>,
}

impl<'w, 'd: 'w, ID: route::Identity> handler::Application<'w, 'd, ID> for Direct<'_> {
    type Conn = Option<Body<'d>>;
    type Build = convert::Infallible;
    type Wire = Identity;
    type Native = crate::common::Fixed;
    type WireFailure = failures::Close;
    type Activity = ();
    type Closing = events::Enabled;
    type Egress = Body<'d>;
    type EgressTag = ();
    type EgressMode = exec::Guaranteed<bound::Unbounded>;
    type Input = receive::Delivery<receive::Borrowed, false, false>;
    type Peer = ();

    fn connection(self: Pin<&Self>, _: &Seed, (): (), _: &()) -> Result<Self::Conn, Self::Build> {
        Ok(self.body.take().map(Body::from))
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
        _: R,
        driver: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        self.seen.publish(state, &mut conn, driver);
        Outcome::Continue
    }
}

impl<'w, 'd: 'w, ID: route::Identity> events::Closing<'w, 'd, ID, Self> for Direct<'_> {
    fn closing(self: Pin<&mut Self>, _: &mut Option<Body<'d>>, end: events::End<'_, 'd, ID>) {
        observe_end(end, &self.seen.closed, Some(&self.seen.retired));
    }
}

pub struct Bounded<'a>(pub(crate) &'a Writes);

impl<'w, 'd: 'w, ID: route::Identity> handler::Application<'w, 'd, ID> for Bounded<'_> {
    type Conn = Option<Body<'d>>;
    type Build = convert::Infallible;
    type Wire = Identity;
    type Native = crate::common::Fixed;
    type WireFailure = failures::Close;
    type Activity = events::Enabled;
    type Closing = events::Enabled;
    type Egress = Body<'d>;
    type EgressTag = ();
    type EgressMode = exec::Guaranteed<bound::AtMost<0>>;
    type Input = receive::Delivery<receive::Borrowed, false, false>;
    type Peer = ();

    fn connection(self: Pin<&Self>, _: &Seed, (): (), _: &()) -> Result<Self::Conn, Self::Build> {
        Ok(Some(Body::from(RESPONSE)))
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
        _: R,
        driver: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        assert_eq!(
            state
                .as_ref()
                .map(|body| data::Payload::extent::<true>(body).resident()),
            Some(ResidentSize::new(0))
        );
        self.0.publish(state, &mut conn, driver);
        let mut backing = MaybeUninit::uninit();
        assert!(matches!(
            write::Turn::<_>::try_admit::<false>(&mut conn, driver, &mut backing),
            Err(Admission::Deferred(write::Deferred::Capacity))
        ));
        assert!(!self.0.called.get());
        Outcome::Continue
    }
}

impl<'w, 'd: 'w, ID: route::Identity> events::Activity<'w, 'd, ID, Self> for Bounded<'_> {
    fn wake(
        self: Pin<&mut Self>,
        state: &mut Option<Body<'d>>,
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
        driver: &mut driver::Local<'d>,
        reason: events::Wake,
    ) {
        if matches!(reason, events::Wake::Activate) && !self.0.called.get() {
            let mut backing = MaybeUninit::uninit();
            match write::Turn::<_>::try_admit::<false>(&mut conn, driver, &mut backing) {
                Ok(mut output) => {
                    self.0.called.set(true);
                    assert!(state.is_none());
                    assert_eq!(output.get_mut().header().write_byte(0xc5), Ok(()));
                    drop(write::Turn::finish(output, write::End::Close));
                }
                Err(cause) => assert!(matches!(cause, Admission::Deferred(_)), "{cause:?}"),
            }
        }
    }
}

impl<'w, 'd: 'w, ID: route::Identity> events::Closing<'w, 'd, ID, Self> for Bounded<'_> {
    fn closing(self: Pin<&mut Self>, _: &mut Option<Body<'d>>, end: events::End<'_, 'd, ID>) {
        observe_end(end, &self.0.closed, Some(&self.0.retired));
    }
}

pub struct Boxed;

impl bound::Bound for Boxed {
    type Finite = ();
    type Stored<'a, T: 'a> = Box<T>;

    const LIMIT: bound::Limit<Self::Finite> = bound::Limit::AtMost(0, ());

    fn store<'a, T: 'a>((): Self::Finite, value: T) -> Self::Stored<'a, T> {
        Box::new(value)
    }

    fn get_mut<'a: 'b, 'b, T: 'a>(value: &'b mut Self::Stored<'a, T>) -> &'b mut T {
        value
    }

    fn into_inner<'a, T: 'a>(value: Self::Stored<'a, T>) -> T {
        *value
    }
}

pub struct Stored<'a> {
    pub(crate) released: Gate,
    pub(crate) retired: Gate,
    pub(crate) events: &'a Trace<Event, 16>,
}

impl<'w, 'd: 'w, ID: route::Identity> handler::Application<'w, 'd, ID> for Stored<'_> {
    type Conn = ();
    type Build = convert::Infallible;
    type Wire = Teardown;
    type Native = crate::common::Fixed;
    type WireFailure = failures::Close;
    type Activity = ();
    type Closing = events::Enabled;
    type Egress = storage::Tagged<storage::Shared<resident::State<'d>>, Release>;
    type EgressTag = ();
    type EgressMode = exec::Guaranteed<Boxed>;
    type Input = receive::Delivery<receive::Retained, false, false>;
    const RETENTION: Retention = Retention::new(1, 0);
    type Peer = ();

    fn connection(self: Pin<&Self>, _: &Seed, (): (), _: &()) -> Result<Self::Conn, Self::Build> {
        Ok(())
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut (),
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
        input: Chunk<'w, 'd, Teardown, crate::common::Open>,
        driver: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        self.events.record(Event::Stored(
            conn.work().remaining(),
            self.released.hits(),
            conn.pending(),
        ));
        for step in 0..3 {
            let bytes = if step == 1 {
                match storage::Shared::try_copy(RESPONSE) {
                    Ok(bytes) => storage::Shared::<resident::State<'d>>::from(bytes),
                    Err(cause) => {
                        self.events.record(Event::Storage(cause));
                        return Outcome::Failed(receive::Failure::Contract);
                    }
                }
            } else {
                storage::Shared::<resident::State<'d>>::from(RESPONSE)
            };
            let payload = storage::Tagged::new(bytes, Release(self.released.clone()));
            let mut backing = MaybeUninit::uninit();
            let output = match write::Turn::try_admit::<false>(&mut conn, driver, &mut backing) {
                Ok(output) => output,
                Err(cause) => {
                    self.events.record(Event::Output(cause));
                    return Outcome::Failed(receive::Failure::Contract);
                }
            };
            match step {
                0 => drop(write::Turn::stage(output, payload)),
                1 => {
                    let charge = data::Payload::extent::<true>(&payload);
                    let output = write::Turn::stage(output, payload);
                    let (output, _, _) = write::Staged::measure(output);
                    self.events.record(Event::Measured(
                        charge,
                        write::Staged::try_publish(output, (), write::End::Open),
                    ));
                }
                _ => {
                    let result = write::Staged::try_publish(
                        write::Turn::stage(output, payload),
                        (),
                        write::End::Close,
                    );
                    let failed = result.is_err();
                    self.events.record(Event::Published(result));
                    if failed {
                        return Outcome::Failed(receive::Failure::Contract);
                    }
                    let mut refused = MaybeUninit::uninit();
                    assert!(matches!(
                        write::Turn::<_>::try_admit::<false>(&mut conn, driver, &mut refused),
                        Err(Admission::Deferred(write::Deferred::Capacity))
                    ));
                    let expected = if self.retired.hits() == 0 { b"S" } else { b"T" };
                    assert_eq!(input.as_ref(), expected);
                }
            }
            self.events.record(Event::Stored(
                conn.work().remaining(),
                self.released.hits(),
                conn.pending(),
            ));
        }
        Outcome::Continue
    }
}

impl<'w, 'd: 'w, ID: route::Identity> events::Closing<'w, 'd, ID, Self> for Stored<'_> {
    fn closing(self: Pin<&mut Self>, _: &mut (), end: events::End<'_, 'd, ID>) {
        if let events::End::Retired(_) = end {
            self.retired.hit();
        }
    }
}
