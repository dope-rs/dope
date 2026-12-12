use {
    crate::common::manifold::listener::coupled::QUEUED_BODY,
    dope_core::{
        driver::{self, Seed, route},
        io::transfer,
    },
    dope_manifold::{
        app::receive::{self, Outcome},
        network::{
            conn::{
                Stated,
                egress::{self, exec, reserve::error::Full},
            },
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
            conn::Bundle<'d, ID, Identity, storage::Shared<resident::State<'d>>>,
        >,
        driver: &mut driver::Local<'d>,
    ) {
        while *state < 3 {
            let commits = self.commits.clone();
            let mut callback = None;
            let result = if self.changed.replace(false) {
                let mut place = MaybeUninit::uninit();
                let value =
                    slot::Vacant::new(&mut place).insert((egress::NonEmpty::from_array(b"C"), ()));
                match conn.try_send(value, driver) {
                    Ok(()) => {
                        callback = Some(*state);
                        *state += 1;
                        commits.set(commits.get() + 1);
                        conn.close_after(Stated::Handler);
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
                let mut backing = MaybeUninit::uninit();
                match write::raw::Turn::try_prefix(conn, driver, &mut backing) {
                    Ok(mut output) => {
                        let mut prefix = output.get_mut().header();
                        assert!(prefix.write_byte(b'A' + *state).is_ok());
                        *state += 1;
                        commits.set(commits.get() + 1);
                        drop(write::raw::Turn::finish(output, write::End::Open));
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
                conn.close_after(Stated::Handler);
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
    type Native = crate::common::Fixed;
    type WireFailure = failures::Close;
    type Activity = events::Enabled;
    type Closing = events::Enabled;
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = exec::Fallible;
    type Input = receive::Delivery<receive::Borrowed, false, false>;
    type Peer = ();

    fn connection(self: Pin<&Self>, _: &Seed, (): (), _: &()) -> Result<Self::Conn, Self::Build> {
        Ok(0)
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut u8,
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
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
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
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
        if let events::End::Closing { .. } = end {
            self.get_mut().gate.hit();
        }
    }
}

pub struct Zero {
    pub(crate) gate: Gate,
    pub(crate) attempts: Rc<Cell<Vec<Result<ZeroEvent, error::Admission>>>>,
}

pub struct ZeroEvent {
    pub input: usize,
    pub work: [usize; 3],
    pub capacity: usize,
    pub pending: egress::Pending,
    pub allocations: (usize, usize),
}

impl Zero {
    fn try_output<'w, 'd: 'w, ID: route::Identity>(
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
        driver: &mut driver::Local<'d>,
        input: usize,
    ) -> Result<ZeroEvent, error::Admission> {
        let work = conn.work();
        let before = work.remaining();
        let mut backing = MaybeUninit::uninit();
        let turn = write::raw::Turn::try_admit::<true>(&mut conn, driver, &mut backing)?;
        drop(write::raw::Turn::finish(turn, write::End::Open));
        assert_eq!(work.remaining(), before);

        for extra in [0, 1] {
            let mut source = None;
            let mut left = transfer::MAX_BYTES + extra;
            while left != 0 {
                let len = left.min(QUEUED_BODY.len());
                let bytes = storage::Shared::<resident::State<'_>>::from(&QUEUED_BODY[..len]);
                if let Some(segment) = segments::raw::Data::new(bytes) {
                    assert!(segments::raw::Data::try_extend(&mut source, segment).is_ok());
                }
                left -= len;
            }
            assert!(match source {
                Some(source) => {
                    let mut backing = MaybeUninit::uninit();
                    let mut output =
                        write::raw::Turn::try_admit::<false>(&mut conn, driver, &mut backing)?;
                    assert!(output.get_mut().header().write_byte(b'X').is_ok());
                    let staged = write::raw::Turn::stage(output, source);
                    let result = write::raw::Staged::try_publish(staged, (), write::End::Open);
                    matches!((extra, result),
                        (0, Err(egress::Failure::Mismatch(egress::Cause::Wire(WireError::Total(cause)))))
                        | (1, Err(egress::Failure::Mismatch(egress::Cause::Payload(load::Error::Transfer(cause)))))
                            if cause.actual() == transfer::MAX_BYTES + 1
                    )
                }
                None => false,
            });
            assert_eq!(work.remaining(), before);
            assert!(matches!(conn.pending(), egress::Pending::Absent));
        }

        let measure = Tracker::begin();
        let mut backing = MaybeUninit::uninit();
        let mut output = write::raw::Turn::try_prefix(&mut conn, driver, &mut backing)?;
        let mut header = output.get_mut().header();
        let capacity = header.remaining();
        assert!(header.write_byte(b'X').is_ok());
        write::raw::Turn::discard(output, write::End::Open);
        let refunded = work.remaining();
        let pending = conn.pending();

        let mut backing = MaybeUninit::uninit();
        let mut output = write::raw::Turn::try_prefix(&mut conn, driver, &mut backing)?;
        assert!(output.get_mut().header().write_byte(b'Z').is_ok());
        drop(write::raw::Turn::finish(output, write::End::Close));
        let activity = measure.finish();
        Ok(ZeroEvent {
            input,
            work: [before, refunded, work.remaining()],
            capacity,
            pending,
            allocations: (activity.allocations, activity.allocated_bytes),
        })
    }
}

impl<'w, 'd: 'w, ID: route::Identity> Application<'w, 'd, ID> for Zero {
    type Conn = ();
    type Build = convert::Infallible;
    type Wire = Identity;
    type Native = crate::common::Fixed;
    type WireFailure = failures::Close;
    type Activity = ();
    type Closing = events::Enabled;
    type Egress = segments::raw::Data<'d>;
    type EgressTag = ();
    type EgressMode = exec::Guaranteed<bound::AtMost<0>>;
    type Input = receive::Delivery<receive::Borrowed, false, false>;
    type Peer = ();

    fn connection(self: Pin<&Self>, _: &Seed, (): (), _: &()) -> Result<Self::Conn, Self::Build> {
        Ok(())
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut (),
        conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
        chunk: R,
        driver: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        let result = Self::try_output(conn, driver, chunk.as_ref().len());
        let outcome = if result.is_ok() {
            Outcome::Continue
        } else {
            Outcome::CloseAfter
        };
        self.attempts.push(result);
        outcome
    }
}

impl<'w, 'd: 'w, ID: route::Identity> events::Closing<'w, 'd, ID, Self> for Zero {
    fn closing(self: Pin<&mut Self>, _: &mut (), end: events::End<'_, 'd, ID>) {
        if let events::End::Closing { .. } = end {
            self.get_mut().gate.hit();
        }
    }
}
