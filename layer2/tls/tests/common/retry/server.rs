use crate::common::{
    native,
    retry::{AFTER, Body, Case, Error, FIRST, PARTIAL_BYTES, Route, SIBLING, Seen, Wire},
};
use dope::core::{
    driver::{self, Seed, result::SubmitCause, retained::flight, route},
    io::fd::handles::Descriptor,
};
use dope::manifold::network::listener::native::Fixed;
use dope::manifold::{
    app::receive::{self, limits},
    network::{
        conn::{
            Stated,
            egress::{NonEmpty, Pending, exec},
        },
        listener::{
            conn::{
                self,
                write::{Deferred, body},
            },
            handler::{self, events, failures},
        },
        wire::{receive::scoped, terminal},
    },
};
use dope_test::harness::signals::Progress as _;
use dope_tls::tls::endpoint::ReceivePool;
use o3::{
    buffer::{
        self, Residency as _, bytes,
        hold::{self, limits::Bound},
        resident::{self, bound::Unbounded},
    },
    mem::{self, slot},
};
use std::{convert::Infallible, marker::PhantomData, mem::MaybeUninit, pin::Pin, task::Poll};

type Path = <Route as route::Identity>::Path;
type Ctx<'a, 'w, 'd, P> = conn::Ctx<'a, 'w, 'd, conn::Bundle<'d, Route, Wire<P>, Body<'d>, u8>>;
const TAGS: [u8; 2] = [17, 23];

pub(super) struct Server<'a, 'd, P> {
    pub(super) pool: PhantomData<fn() -> P>,
    pub(super) seen: &'a Seen<'d>,
    pub(super) budget: &'a resident::Budget<'d>,
    pub(super) bodies: [Option<Body<'d>>; 2],
    pub(super) pressure: Option<(
        Descriptor<'d>,
        flight::raw::Slots<'d, Route>,
        route::Target<'d, Route>,
    )>,
}
impl<'w, 'd: 'w, P: ReceivePool + 'd> handler::Application<'w, 'd, Route> for Server<'_, 'd, P> {
    type Conn = bool;
    type Build = Infallible;
    type Wire = Wire<P>;
    type Native = Fixed;
    type WireFailure = Self;
    type Activity = events::Enabled;
    type Closing = events::Enabled;
    type Egress = Body<'d>;
    type EgressTag = u8;
    type EgressMode = exec::Fallible;
    type Input = receive::Delivery<receive::Scoped, true, true>;
    type Peer = ();

    fn connection(
        self: Pin<&Self>,
        _: &Seed,
        (): (),
        _: &resident::Budget<'d, Path>,
    ) -> Result<bool, Infallible> {
        Ok(false)
    }
    fn seal(self: Pin<&mut Self>) -> Pin<&mut Self> {
        for link in &self.seen.links {
            link.output.armed.set(false);
        }
        self
    }
    fn accept(self: Pin<&mut Self>, _: &mut bool, conn: Ctx<'_, 'w, 'd, P>) -> receive::Outcome {
        let seen = self.seen;
        let index = conn.id().index().into_usize();
        let link = &seen.links[index];
        link.id.set(Some(conn.id()));
        link.target.set(Some(conn.control().wake_target()));
        receive::Outcome::Continue
    }
    fn is_blocked(
        self: Pin<&Self>,
        _: &bool,
        _: conn::Ref<'_, 'w, 'd, Route, Wire<P>>,
        _: Pending,
    ) -> bool {
        self.seen.scoped.blocked.get()
    }

    fn released(
        self: Pin<&mut Self>,
        id: conn::Id<'d, Route>,
        body: slot::Occupied<'_, Body<'d>>,
        tag: u8,
        status: handler::Disposition,
    ) {
        let index = id.index().into_usize();
        let output = &self.seen.links[index].output;
        if tag != TAGS[index] {
            self.seen.fail(Error::Tag);
        }
        if body.as_ref().as_ptr() != output.address.get() || output.returned.handle().hits() != 0 {
            self.seen.fail(Error::Response(index));
        }
        if self.seen.case == Case::Partial && index == 0 {
            if body.len() != PARTIAL_BYTES
                || !body.as_ref().iter().all(|byte| *byte == b'x')
                || body.resident() != PARTIAL_BYTES
                || self.budget.resident() != PARTIAL_BYTES
                || !matches!(status, handler::Disposition::Closed)
            {
                self.seen.fail(Error::Response(index));
            }
        } else if !matches!(status, handler::Disposition::Sent) {
            self.seen.fail(Error::Response(index));
        }
        output.returned.handle().hit();
    }

    fn retention(&self) -> limits::Budget {
        limits::Budget::new(Bound::new(4096), 0)
    }
    fn receive<'s, R: bytes::TryRetain>(
        self: Pin<&mut Self>,
        _: &mut bool,
        conn: Ctx<'_, 'w, 'd, P>,
        mut input: Option<scoped::Head<'s, 'w, 'd, Wire<P>, Path>>,
        _: &mut driver::Local<'d>,
    ) -> Result<receive::Outcome, scoped::Pending<'s>>
    where
        'w: 's,
    {
        let seen = self.seen;
        let index = conn.id().index().into_usize();
        if conn.control().protocol() != Poll::Ready(None) {
            seen.fail(Error::Receive);
        }
        while let Some(head) = input {
            let bytes = head.input();
            let bytes = bytes.as_ref();
            let staged = seen.case == Case::Scoped && bytes == FIRST;
            if staged
                || seen.case == Case::Scoped
                    && bytes == b"second tail"
                    && bytes.as_ptr() == seen.scoped.native.get()
            {
                if staged && bytes.as_ptr() == seen.scoped.native.get() {
                    seen.fail(Error::Staging);
                }
                let mut saved = MaybeUninit::<Body<'d>>::uninit();
                let saved = match hold::raw::Retain::try_retain(
                    buffer::View::new(head.input()),
                    *head.budget(),
                    slot::Vacant::new(&mut saved),
                ) {
                    Ok(saved) => saved.into_inner(),
                    Err(error) => {
                        seen.fail(Error::Retain(error));
                        return Err(head.defer());
                    }
                };
                if saved.as_ref().as_ptr() != bytes.as_ptr() {
                    seen.fail(Error::Staging);
                }
                if staged {
                    *seen.scoped.retained.borrow_mut() = saved.try_owned().map(Some);
                    seen.scoped.staged.handle().hit();
                } else {
                    *seen.scoped.previous.borrow_mut() = Some(saved);
                }
            }
            if !staged {
                if seen.case == Case::Scoped && bytes == SIBLING {
                    if seen.scoped.sibling.get().is_null() {
                        seen.scoped.sibling.set(bytes.as_ptr());
                        seen.scoped.blocked.set(true);
                        seen.links[index].input.ready.handle().hit();
                        return Err(head.defer());
                    }
                    if bytes.as_ptr() != seen.scoped.sibling.get() {
                        seen.fail(Error::Staging);
                    }
                    seen.scoped.replayed.handle().hit();
                } else {
                    if seen.case == Case::Scoped {
                        if bytes != AFTER && bytes != b"second tail" && bytes != b"B" {
                            seen.fail(Error::Receive);
                        }
                    } else if !bytes.iter().all(|byte| *byte == b'A' + index as u8) {
                        seen.fail(Error::Receive);
                    }
                    seen.links[index].input.record(bytes.len());
                }
            }
            input = match head.finish() {
                Ok(rest) => rest,
                Err(error) => {
                    seen.fail(Error::Cursor(error));
                    return Ok(receive::Outcome::Continue);
                }
            };
        }
        Ok(receive::Outcome::Continue)
    }
}

impl<'w, 'd: 'w, P: ReceivePool + 'd> events::Activity<'w, 'd, Route, Self> for Server<'_, 'd, P> {
    fn wake(
        self: Pin<&mut Self>,
        used: &mut bool,
        mut conn: Ctx<'_, 'w, 'd, P>,
        driver: &mut driver::Local<'d>,
        reason: events::Wake,
    ) {
        if let events::Wake::Activate = reason {
            let this = self.get_mut();
            let index = conn.id().index().into_usize();
            let link = &this.seen.links[index];
            if !link.output.armed.get() || *used {
                return;
            }
            link.output.armed.set(false);
            if index == 1 && matches!(this.seen.case, Case::Close | Case::Full) {
                if let Some((socket, flights, target)) = &this.pressure {
                    let mut admitted = 0;
                    for _ in 0..513 {
                        match flights.shutdown(driver, socket, *target) {
                            Ok(flight) => {
                                drop(flight);
                                admitted += 1;
                            }
                            Err(error) => {
                                if error.cause() != SubmitCause::Full {
                                    this.seen.fail(Error::Submit(error));
                                }
                                break;
                            }
                        }
                    }
                    if admitted >= 513 {
                        this.seen.fail(Error::Send);
                    }
                    this.seen.pressure.admitted.set(admitted);
                }
                if conn.control().protocol() != Poll::Ready(None) {
                    this.seen.fail(Error::Receive);
                }
                conn.shutdown();
                *used = this.seen.case != Case::Close || link.output.started.handle().hits() != 0;
                link.output.started.handle().hit();
                return;
            }
            let Some(body) = this.bodies[index].take() else {
                this.seen.fail(Error::Response(index));
                return;
            };
            let body = match NonEmpty::<_, Unbounded>::try_bound(body) {
                Ok(body) => body,
                Err(error) => {
                    let (body, cause) = error.into_parts();
                    this.bodies[index] = Some(body);
                    this.seen.fail(Error::Body(cause));
                    return;
                }
            };
            let mut space = mem::raw::Storage::new(());
            let value = space.insert((body, TAGS[index]));
            match conn.try_send(value, driver) {
                Ok(_vacant) => {
                    *used = true;
                    link.output.started.handle().hit();
                    if this.seen.case != Case::Partial {
                        conn.close_after(Stated::Handler);
                    }
                }
                Err(rejected) => {
                    let (value, error) = rejected.into_parts();
                    let (body, tag) = value.take().0;
                    if tag != TAGS[index] {
                        this.seen.fail(Error::Tag);
                    }
                    if body.as_inner().as_ref().as_ptr() != link.output.address.get() {
                        this.seen.fail(Error::Response(index));
                    }
                    this.bodies[index] = Some(body.into_inner());
                    if !matches!(error, body::Error::Deferred(Deferred::Capacity)) {
                        this.seen.fail(Error::Admit(error));
                    }
                    this.seen.delayed.deferred.handle().hit();
                }
            }
        }
    }
}

impl<'w, 'd: 'w, P: ReceivePool + 'd> events::Closing<'w, 'd, Route, Self> for Server<'_, 'd, P> {
    fn closing(self: Pin<&mut Self>, _: &mut bool, end: events::End<'_, 'd, Route>) {
        if let events::End::Closing { id, .. } = end {
            self.seen.links[id.index().into_usize()]
                .closed
                .handle()
                .hit();
        }
    }
}
impl<'a, 'w, 'd: 'w, P: ReceivePool + 'd> failures::Policy<'w, 'd, Server<'a, 'd, P>, Route>
    for Server<'a, 'd, P>
{
    fn open_failed(app: Pin<&mut Server<'a, 'd, P>>, error: failures::Open<'w, Wire<P>>) {
        app.seen.fail(Error::Native(match error {
            failures::Open::Wire(error) => native::Error::Config(error.into_cause()),
            failures::Open::Peer(error) => native::Error::Socket(error),
        }));
    }
    fn wire_failed(
        app: Pin<&mut Server<'a, 'd, P>>,
        _: &mut bool,
        conn: Ctx<'_, 'w, 'd, P>,
        error: terminal::Error<'w, Wire<P>>,
    ) {
        if app.seen.case != Case::Failed || conn.id().index().into_usize() != 0 {
            app.seen.fail(Error::Receive);
        }
        if conn.control().protocol() != Poll::Ready(None) {
            app.seen.fail(Error::Receive);
        }
        match error.into_parts() {
            (dope_tls::Error::Tls(rustls::Error::DecryptError), None) => {}
            (cause, closing) => {
                let mut errors = app.seen.errors.borrow_mut();
                errors.push(Error::Tls(cause));
                if let Some(cause) = closing {
                    errors.push(Error::Tls(cause));
                }
            }
        }
        app.seen.failures.handle().hit();
    }
}
