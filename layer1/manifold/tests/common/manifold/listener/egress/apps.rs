use std::mem::MaybeUninit;
use std::net::IpAddr;
use std::{cell::Cell, convert, mem, pin::Pin, rc::Rc};

use dope_core::driver::{self, Seed, route};
use dope_manifold::{
    app::{receive, receive::Outcome},
    network::{
        conn::egress::exec,
        listener::{
            conn::write,
            handler::{self, events, failures},
        },
        wire::Identity,
    },
};
use dope_net::link::egress::data;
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

pub struct State<'d> {
    pub(crate) body: Option<storage::Shared<resident::State<'d>>>,
}

pub struct Direct<F> {
    pub(crate) closed: Gate,
    pub(crate) retired: Gate,
    pub(crate) body: Cell<Option<storage::Shared>>,
    pub(crate) observe: F,
}

impl<'w, 'd: 'w, ID: route::Identity, F: Fn(Event)> handler::Application<'w, 'd, ID> for Direct<F> {
    type Conn = State<'d>;
    type Build = convert::Infallible;
    type Wire = Identity;
    type Native = crate::common::Fixed;
    type WireFailure = failures::Close;
    type Activity = ();
    type Closing = events::Enabled;
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = exec::Guaranteed<bound::Unbounded>;
    type Input = receive::Borrowed;

    fn connection(
        self: Pin<&Self>,
        _: &Seed,
        _: Option<&IpAddr>,
        _: &(),
    ) -> Result<Self::Conn, Self::Build> {
        Ok(State {
            body: self
                .body
                .take()
                .map(storage::Shared::<resident::State<'_>>::from),
        })
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut State<'d>,
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
        _: R,
        driver: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        let mut consumed = None;
        let measure = Tracker::begin();
        let result = 'write: {
            {
                let mut backing = MaybeUninit::uninit();
                let mut output =
                    match write::raw::Turn::try_admit::<false>(&mut conn, driver, &mut backing) {
                        Ok(output) => output,
                        Err(cause) => break 'write Err(Event::Output(cause)),
                    };
                if let Err(cause) = output.get_mut().header().write_byte(0xff) {
                    break 'write Err(Event::Header(cause));
                }
                mem::forget(output);
            }
            let mut backing = MaybeUninit::uninit();
            let mut output =
                match write::raw::Turn::try_admit::<false>(&mut conn, driver, &mut backing) {
                    Ok(output) => output,
                    Err(cause) => break 'write Err(Event::Output(cause)),
                };
            let mut prefix = output.get_mut().header();
            {
                let mut staged = match prefix.try_split(1, 2) {
                    Ok(staged) => staged,
                    Err(cause) => break 'write Err(Event::Header(cause)),
                };
                if let Err(cause) = staged.body().write_slice(b"xx") {
                    break 'write Err(Event::Header(cause));
                }
            }
            if let Err(cause) = prefix.write_byte(0xa5) {
                break 'write Err(Event::Header(cause));
            }
            let body = state.body.take();
            consumed = body.as_ref().map(|body| body.as_ref().len());
            match body {
                Some(body) => {
                    if let Err(cause) = write::raw::Staged::try_publish(
                        write::raw::Turn::stage(output, body),
                        (),
                        write::End::Close,
                    ) {
                        break 'write Err(Event::Published(Err(cause)));
                    }
                }
                None => drop(write::raw::Turn::finish(output, write::End::Close)),
            }
            Ok(())
        };
        let activity = measure.finish();
        match result {
            Ok(()) => {
                (self.observe)(Event::Written(
                    consumed,
                    (activity.allocations, activity.allocated_bytes),
                ));
                Outcome::Continue
            }
            Err(event) => {
                (self.observe)(event);
                Outcome::Failed(receive::Failure::Contract)
            }
        }
    }
}

impl<'w, 'd: 'w, ID: route::Identity, F: Fn(Event)> events::Closing<'w, 'd, ID, Self>
    for Direct<F>
{
    fn closing(self: Pin<&mut Self>, _: &mut State<'d>, end: events::End<'_, 'd, ID>) {
        let gate = match end {
            events::End::Closing(_) => &self.closed,
            events::End::Retired(_) => &self.retired,
        };
        gate.hit();
    }
}

pub struct Bounded<F> {
    pub(crate) closed: Gate,
    pub(crate) retired: Gate,
    pub(crate) called: Rc<Cell<bool>>,
    pub(crate) observe: F,
}

impl<'w, 'd: 'w, ID: route::Identity, F: Fn(Event)> handler::Application<'w, 'd, ID>
    for Bounded<F>
{
    type Conn = State<'d>;
    type Build = convert::Infallible;
    type Wire = Identity;
    type Native = crate::common::Fixed;
    type WireFailure = failures::Close;
    type Activity = events::Enabled;
    type Closing = events::Enabled;
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = exec::Guaranteed<bound::AtMost<0>>;
    type Input = receive::Borrowed;

    fn connection(
        self: Pin<&Self>,
        _: &Seed,
        _: Option<&IpAddr>,
        _: &(),
    ) -> Result<Self::Conn, Self::Build> {
        Ok(State {
            body: Some(storage::Shared::<resident::State<'_>>::from(RESPONSE)),
        })
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut State<'d>,
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
        _: R,
        driver: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        (self.observe)(Event::Resident(
            state
                .body
                .as_ref()
                .map(|body| data::raw::Payload::extent::<true>(body).resident()),
        ));
        let mut consumed = None;
        let measure = Tracker::begin();
        let result = 'write: {
            let mut backing = MaybeUninit::uninit();
            let mut output =
                match write::raw::Turn::try_admit::<false>(&mut conn, driver, &mut backing) {
                    Ok(output) => output,
                    Err(cause) => break 'write Err(Event::Output(cause)),
                };
            let mut prefix = output.get_mut().header();
            if let Err(cause) = prefix.write_byte(0xb5) {
                break 'write Err(Event::Header(cause));
            }
            let body = state.body.take();
            consumed = body.as_ref().map(|body| body.as_ref().len());
            match body {
                Some(body) => {
                    if let Err(cause) = write::raw::Staged::try_publish(
                        write::raw::Turn::stage(output, body),
                        (),
                        write::End::Open,
                    ) {
                        break 'write Err(Event::Published(Err(cause)));
                    }
                }
                None => drop(write::raw::Turn::finish(output, write::End::Open)),
            }
            Ok(())
        };
        let activity = measure.finish();
        match result {
            Ok(()) => (self.observe)(Event::Written(
                consumed,
                (activity.allocations, activity.allocated_bytes),
            )),
            Err(event) => {
                (self.observe)(event);
                return Outcome::Failed(receive::Failure::Contract);
            }
        }
        let mut body = None;
        let mut backing = MaybeUninit::uninit();
        let result = match write::raw::Turn::try_admit::<false>(&mut conn, driver, &mut backing) {
            Ok(output) => {
                self.called.set(true);
                body = Some(state.body.take().map(|body| body.as_ref().len()));
                drop(write::raw::Turn::finish(output, write::End::Open));
                Ok(())
            }
            Err(cause) => Err(cause),
        };
        (self.observe)(Event::Deferred {
            body,
            called: self.called.get(),
            result,
        });
        Outcome::Continue
    }
}

impl<'w, 'd: 'w, ID: route::Identity, F: Fn(Event)> events::Activity<'w, 'd, ID, Self>
    for Bounded<F>
{
    fn wake(
        self: Pin<&mut Self>,
        state: &mut State<'d>,
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
        driver: &mut driver::Local<'d>,
        reason: events::Wake,
    ) {
        if let events::Wake::Activate = reason {
            let this = self.as_ref().get_ref();
            if this.called.get() {
                return;
            }
            let event = 'write: {
                let mut backing = MaybeUninit::uninit();
                let mut output =
                    match write::raw::Turn::try_admit::<false>(&mut conn, driver, &mut backing) {
                        Ok(output) => output,
                        Err(cause) => {
                            break 'write Event::Activated {
                                body: None,
                                result: Err(cause),
                            };
                        }
                    };
                let mut prefix = output.get_mut().header();
                this.called.set(true);
                let body = Some(state.body.as_ref().map(|body| body.as_ref().len()));
                if let Err(cause) = prefix.write_byte(0xc5) {
                    break 'write Event::Header(cause);
                }
                drop(write::raw::Turn::finish(output, write::End::Close));
                Event::Activated {
                    body,
                    result: Ok(()),
                }
            };
            if matches!(&event, Event::Header(_)) {
                conn.close_after();
            }
            (this.observe)(event);
        }
    }
}

impl<'w, 'd: 'w, ID: route::Identity, F: Fn(Event)> events::Closing<'w, 'd, ID, Self>
    for Bounded<F>
{
    fn closing(self: Pin<&mut Self>, _: &mut State<'d>, end: events::End<'_, 'd, ID>) {
        let gate = match end {
            events::End::Closing(_) => &self.closed,
            events::End::Retired(_) => &self.retired,
        };
        gate.hit();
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
    type Wire = Identity;
    type Native = crate::common::Fixed;
    type WireFailure = failures::Close;
    type Activity = ();
    type Closing = events::Enabled;
    type Egress = Release<storage::Shared<resident::State<'d>>>;
    type EgressTag = ();
    type EgressMode = exec::Guaranteed<Boxed>;
    type Input = receive::Borrowed;

    fn connection(
        self: Pin<&Self>,
        _: &Seed,
        _: Option<&IpAddr>,
        _: &(),
    ) -> Result<Self::Conn, Self::Build> {
        Ok(())
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut (),
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
        _: R,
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
            let payload = Release {
                bytes,
                gate: self.released.clone(),
            };
            let mut backing = MaybeUninit::uninit();
            let output = match write::raw::Turn::try_admit::<false>(&mut conn, driver, &mut backing)
            {
                Ok(output) => output,
                Err(cause) => {
                    self.events.record(Event::Output(cause));
                    return Outcome::Failed(receive::Failure::Contract);
                }
            };
            match step {
                0 => drop(write::raw::Turn::stage(output, payload)),
                1 => {
                    let charge = data::raw::Payload::extent::<true>(&payload);
                    let output = write::raw::Turn::stage(output, payload);
                    let (output, _, _) = write::raw::Staged::measure(output);
                    self.events.record(Event::Measured(
                        charge,
                        write::raw::Staged::try_publish(output, (), write::End::Open),
                    ));
                }
                _ => {
                    let result = write::raw::Staged::try_publish(
                        write::raw::Turn::stage(output, payload),
                        (),
                        write::End::Close,
                    );
                    let failed = result.is_err();
                    self.events.record(Event::Published(result));
                    if failed {
                        return Outcome::Failed(receive::Failure::Contract);
                    }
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
