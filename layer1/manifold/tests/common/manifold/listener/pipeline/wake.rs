use std::net::IpAddr;
use {
    crate::common::manifold::listener::coupled::QUEUED_BODY,
    dope_core::{
        driver::{self, Seed, route},
        io::transfer,
    },
    dope_manifold::{
        app::receive::{self, Outcome},
        network::{
            conn::egress::{self, exec, reserve::error::Full},
            listener::{
                conn::{
                    self,
                    write::{self, body, error},
                },
                handler::{Application, events, failures},
            },
            wire::Identity,
        },
    },
    dope_net::link::egress::{WireError, load},
    dope_test::{
        alloc::Tracker,
        harness::{observe::VecCellExt as _, signals::Gate},
    },
    o3::{
        buffer::{
            bytes::TryRetain,
            resident::{self, bound},
            segments, storage,
            write::Sink as _,
        },
        mem::slot,
    },
    std::{cell::Cell, convert, mem::MaybeUninit, pin::Pin, rc::Rc},
};

pub enum Event {
    Chunk(usize),
    Write(Option<u8>, Result<(), error::Admission>),
}

pub struct Wake {
    pub(crate) gate: Gate,
    pub(crate) commits: Rc<Cell<u32>>,
    pub(crate) defers: Rc<Cell<u32>>,
    pub(crate) wakes: Rc<Cell<u32>>,
    pub(crate) changed: Cell<bool>,
    pub(crate) events: Rc<Cell<Vec<Event>>>,
}

impl Wake {
    pub(crate) fn drain<'d, ID: route::Identity>(
        &self,
        state: &mut u8,
        conn: &mut conn::Ctx<
            '_,
            '_,
            'd,
            ID,
            Identity,
            storage::Shared<resident::State<'d>>,
            (),
            exec::Fallible,
        >,
        driver: &mut driver::Local<'d>,
    ) {
        while *state < 3 {
            let commits = self.commits.clone();
            let mut callback = None;
            let result = if self.changed.replace(false) {
                let mut place = MaybeUninit::uninit();
                let value = slot::raw::Vacant::new(&mut place)
                    .insert((egress::NonEmpty::from_array(b"C"), ()));
                match conn.try_send(value, driver) {
                    Ok(()) => {
                        callback = Some(*state);
                        *state += 1;
                        commits.set(commits.get() + 1);
                        conn.close_after();
                        Ok(())
                    }
                    Err(rejected) => match rejected.into_parts().1 {
                        body::Error::Deferred(cause) => Err(error::Admission::Deferred(cause)),
                        body::Error::Closed => Err(error::Admission::Closed),
                        body::Error::Rejected(cause) => Err(error::Admission::Rejected(cause)),
                        body::Error::Unavailable(cause) => Err(error::Admission::Rejected(
                            egress::Reject::Geometry(Full::Reserve(cause)),
                        )),
                    },
                }
            } else {
                let mut slot = MaybeUninit::uninit();
                match write::raw::Output::try_prefix(conn, driver, &mut slot) {
                    Ok(mut output) => {
                        let mut prefix = output.get_mut().header();
                        assert!(prefix.write_byte(b'A' + *state).is_ok());
                        *state += 1;
                        commits.set(commits.get() + 1);
                        write::raw::Output::finish(output, write::End::Open);
                        Ok(())
                    }
                    Err(cause) => Err(cause),
                }
            };
            let ready = matches!(&result, Ok(()));
            if matches!(&result, Err(error::Admission::Deferred(_))) {
                self.defers.set(self.defers.get() + 1);
                self.changed.set(true);
            } else if !ready {
                conn.close_after();
            }
            let event = Event::Write(callback, result);
            self.events.push(event);
            if !ready {
                return;
            }
        }
    }
}

impl<'w, 'd: 'w, ID: route::Identity> Application<'w, 'd, ID> for Wake {
    type Conn = u8;
    type Build = convert::Infallible;
    type Wire = Identity;
    type WireFailure = failures::Close;
    type Activity = events::Enabled;
    type Closing = events::Enabled;
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = exec::Fallible;
    type Input = receive::Borrowed;

    fn connection(
        self: Pin<&Self>,
        _: &Seed,
        _: Option<&IpAddr>,
    ) -> Result<Self::Conn, Self::Build> {
        Ok(0)
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut u8,
        mut conn: conn::Ctx<
            '_,
            'w,
            'd,
            ID,
            Identity,
            storage::Shared<resident::State<'d>>,
            (),
            Self::EgressMode,
        >,
        chunk: R,
        driver: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        let event = Event::Chunk(chunk.as_ref().len());
        self.events.push(event);
        self.get_mut().drain(state, &mut conn, driver);
        Outcome::Continue
    }
}

impl<'w, 'd: 'w, ID: route::Identity> events::Activity<'w, 'd, ID, Self> for Wake {
    fn wake(
        self: Pin<&mut Self>,
        state: &mut u8,
        mut conn: conn::Ctx<
            '_,
            'w,
            'd,
            ID,
            Identity,
            storage::Shared<resident::State<'d>>,
            (),
            exec::Fallible,
        >,
        driver: &mut driver::Local<'d>,
        reason: events::Wake,
    ) {
        if let events::Wake::Activate = reason {
            let this = self.get_mut();
            this.wakes.set(this.wakes.get() + 1);
            this.drain(state, &mut conn, driver);
        }
    }
}

impl<'w, 'd: 'w, ID: route::Identity> events::Closing<'w, 'd, ID, Self> for Wake {
    fn closing(self: Pin<&mut Self>, _: &mut u8, end: events::End<'_, 'd, ID>) {
        if let events::End::Closing(_) = end {
            self.get_mut().gate.hit();
        }
    }
}

pub struct Zero {
    pub(crate) gate: Gate,
    pub(crate) attempts: Rc<Cell<Vec<ZeroEvent>>>,
}

pub enum ZeroEvent {
    Zero {
        input: usize,
        before: usize,
        capacity: Option<usize>,
        result: Result<u8, error::Admission>,
        allocations: (usize, usize),
        remaining: usize,
        pending: egress::Pending,
    },
    Sent {
        result: Result<(), error::Admission>,
        allocations: (usize, usize),
        remaining: usize,
    },
}

impl<'w, 'd: 'w, ID: route::Identity> Application<'w, 'd, ID> for Zero {
    type Conn = ();
    type Build = convert::Infallible;
    type Wire = Identity;
    type WireFailure = failures::Close;
    type Activity = ();
    type Closing = events::Enabled;
    type Egress = segments::raw::Data<'d>;
    type EgressTag = ();
    type EgressMode = exec::Guaranteed<bound::AtMost<0>>;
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
        mut conn: conn::Ctx<'_, 'w, 'd, ID, Identity, Self::Egress, (), Self::EgressMode>,
        chunk: R,
        driver: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        let before = conn.work().remaining();
        for extra in [0, 1] {
            let mut source = None;
            let mut left = transfer::MAX_BYTES + extra;
            while left != 0 {
                let len = left.min(QUEUED_BODY.len());
                if let Some(segment) =
                    segments::raw::Data::new(storage::Shared::<resident::State<'_>>::from(
                        &QUEUED_BODY[..len],
                    ))
                {
                    assert!(segments::raw::Data::try_extend(&mut source, segment).is_ok());
                }
                left -= len;
            }
            assert!(match source {
                Some(source) => {
                    let mut slot = MaybeUninit::uninit();
                    match write::raw::Output::try_new(&mut conn, driver, &mut slot) {
                        Ok(mut output) => {
                            assert!(output.get_mut().header().write_byte(b'X').is_ok());
                            matches!((extra, write::raw::Output::try_publish(
                                write::raw::Output::stage(output, source), (), write::End::Open,
                            )),
                                (0, Err(egress::Failure::Mismatch(egress::Cause::Wire(WireError::Total(cause)))))
                                | (1, Err(egress::Failure::Mismatch(egress::Cause::Payload(load::Error::Transfer(cause)))))
                                if cause.actual() == transfer::MAX_BYTES + 1
                            )
                        }
                        Err(_) => false,
                    }
                }
                None => false,
            });
            assert_eq!(conn.work().remaining(), before);
            assert!(matches!(conn.pending(), egress::Pending::Absent));
        }
        let mut capacity = None;
        let measure = Tracker::begin();
        let mut slot = MaybeUninit::uninit();
        let zero = match write::raw::Output::try_prefix(&mut conn, driver, &mut slot) {
            Ok(mut output) => {
                capacity = Some(output.get_mut().header().remaining());
                write::raw::Output::finish(output, write::End::Open);
                Ok(7)
            }
            Err(cause) => Err(cause),
        };
        let activity = measure.finish();
        let zero = ZeroEvent::Zero {
            input: chunk.as_ref().len(),
            before,
            capacity,
            result: zero,
            allocations: (activity.allocations, activity.allocated_bytes),
            remaining: conn.work().remaining(),
            pending: conn.pending(),
        };
        let measure = Tracker::begin();
        let mut slot = MaybeUninit::uninit();
        let sent = match write::raw::Output::try_prefix(&mut conn, driver, &mut slot) {
            Ok(mut output) => {
                assert!(output.get_mut().header().write_byte(b'Z').is_ok());
                write::raw::Output::finish(output, write::End::Close);
                Ok(())
            }
            Err(cause) => Err(cause),
        };
        let activity = measure.finish();
        let sent = ZeroEvent::Sent {
            result: sent,
            allocations: (activity.allocations, activity.allocated_bytes),
            remaining: conn.work().remaining(),
        };
        let mut attempts = self.attempts.take();
        attempts.extend([zero, sent]);
        self.attempts.set(attempts);
        Outcome::Continue
    }
}

impl<'w, 'd: 'w, ID: route::Identity> events::Closing<'w, 'd, ID, Self> for Zero {
    fn closing(self: Pin<&mut Self>, _: &mut (), end: events::End<'_, 'd, ID>) {
        if let events::End::Closing(_) = end {
            self.get_mut().gate.hit();
        }
    }
}
