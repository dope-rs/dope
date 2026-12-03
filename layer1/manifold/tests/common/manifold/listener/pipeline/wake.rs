use o3::buffer::storage;
use o3::buffer::write::Sink as _;
use std::{cell::Cell, convert, pin::Pin, rc::Rc};

use dope_core::{
    driver::{self, route},
    io::transfer,
    driver::Seed,
};
use dope_manifold::network::conn::egress;
use dope_manifold::network::wire::Identity;
use dope_manifold::{
    app::{receive, receive::Outcome},
    network::listener::{
        conn::{self, write},
        handler::{Application, failures},
    },
};
use dope_test::harness::observe::VecCellExt as _;
use dope_test::{alloc::Tracker, harness::signals::Gate};
use o3::buffer::{bytes::TryRetain, resident, resident::bound, segments};

use crate::common::manifold::listener::coupled::QUEUED_BODY;

pub enum Event {
    Chunk(usize),
    Write(Option<u8>, Result<(), write::error::Admission>),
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
            egress::exec::Fallible,
        >,
        driver: &mut driver::Local<'d>,
    ) {
        while *state < 3 {
            let commits = self.commits.clone();
            let mut callback = None;
            let result = if self.changed.replace(false) {
                let mut place = std::mem::MaybeUninit::uninit();
                let value = o3::mem::slot::raw::Vacant::new(&mut place)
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
                        write::body::Error::Deferred(cause) => {
                            Err(write::error::Admission::Deferred(cause))
                        }
                        write::body::Error::Closed => Err(write::error::Admission::Closed),
                        write::body::Error::Rejected(cause) => {
                            Err(write::error::Admission::Rejected(cause))
                        }
                        write::body::Error::Unavailable(cause) => {
                            Err(write::error::Admission::Rejected(write::Reject::Geometry(
                                egress::reserve::error::Full::Reserve(cause),
                            )))
                        }
                    },
                }
            } else {
                let mut output_slot = std::mem::MaybeUninit::uninit();
                match write::raw::Output::try_prefix(conn, driver, &mut output_slot) {
                    Ok(mut output) => {
                        let mut prefix = output.get_mut().header();
                        prefix.write_byte(b'A' + *state).unwrap();
                        *state += 1;
                        commits.set(commits.get() + 1);
                        write::raw::Output::finish(output, write::End::Open);
                        Ok(())
                    }
                    Err(cause) => Err(cause),
                }
            };
            let ready = matches!(&result, Ok(()));
            if matches!(&result, Err(write::error::Admission::Deferred(_))) {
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
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = egress::exec::Fallible;
    type Input = receive::Borrowed;

    fn build_failed(self: Pin<&mut Self>, cause: Self::Build) {
        match cause {}
    }

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<Self::Conn, Self::Build> {
        Ok(0)
    }

    fn activate<'e>(
        self: Pin<&mut Self>,
        state: &mut u8,
        mut conn: conn::Ctx<'e, 'w, 'd, ID, Identity, storage::Shared<resident::State<'d>>, (), Self::EgressMode>,
        driver: &mut driver::Local<'d>,
    ) {
        let this = self.get_mut();
        this.wakes.set(this.wakes.get() + 1);
        this.drain(state, &mut conn, driver);
    }

    fn close(self: Pin<&mut Self>, _: &mut u8, _: conn::Id<'d, ID>) {
        self.get_mut().gate.hit();
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut u8,
        mut conn: conn::Ctx<'_, 'w, 'd, ID, Identity, storage::Shared<resident::State<'d>>, (), Self::EgressMode>,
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

pub struct Zero {
    pub(crate) gate: Gate,
    pub(crate) attempts: Rc<Cell<Vec<ZeroEvent>>>,
}

pub enum ZeroEvent {
    Zero {
        input: usize,
        before: usize,
        capacity: Option<usize>,
        result: Result<u8, write::error::Admission>,
        allocations: (usize, usize),
        remaining: usize,
        pending: egress::Pending,
    },
    Sent {
        result: Result<(), write::error::Admission>,
        allocations: (usize, usize),
        remaining: usize,
    },
}

impl<'w, 'd: 'w, ID: route::Identity> Application<'w, 'd, ID> for Zero {
    type Conn = ();
    type Build = convert::Infallible;
    type Wire = Identity;
    type WireFailure = failures::Close;
    type Egress = segments::raw::Data<'d>;
    type EgressTag = ();
    type EgressMode = egress::exec::Guaranteed<bound::AtMost<0>>;
    type Input = receive::Borrowed;

    fn build_failed(self: Pin<&mut Self>, cause: Self::Build) {
        match cause {}
    }

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<Self::Conn, Self::Build> {
        Ok(())
    }

    fn close(self: Pin<&mut Self>, _: &mut (), _: conn::Id<'d, ID>) {
        self.get_mut().gate.hit();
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
            let mut remaining = transfer::MAX_BYTES + extra;
            while remaining != 0 {
                let len = remaining.min(QUEUED_BODY.len());
                if let Some(segment) =
                    segments::raw::Data::new(storage::Shared::<resident::State<'_>>::from(&QUEUED_BODY[..len]))
                {
                    segments::raw::Data::try_extend(&mut source, segment)
                        .map_err(|error| error.into_parts().1)
                        .expect("body segment");
                }
                remaining -= len;
            }
            assert!(match source {
                Some(source) => {
                    let mut output_slot = std::mem::MaybeUninit::uninit();
                    let mut output = write::raw::Output::try_new(&mut conn, driver, &mut output_slot)
                        .expect("output admission");
                    output
                        .get_mut()
                        .header()
                        .write_byte(b'X')
                        .expect("prefix capacity");
                    let cause = write::raw::Output::try_publish(
                        write::raw::Output::stage(output, source),
                        (),
                        write::End::Open,
                    )
                    .expect_err("oversized publication");
                    matches!((extra, cause),
                        (0, write::body::Failure::Mismatch(write::error::Cause::Wire(dope_net::link::egress::WireError::Total(cause))))
                        | (1, write::body::Failure::Mismatch(write::error::Cause::Payload(dope_net::link::egress::load::Error::Transfer(cause))))
                        if cause.actual() == transfer::MAX_BYTES + 1
                    )
                }
                None => false,
            });
            assert_eq!(conn.work().remaining(), before);
            assert!(matches!(conn.pending(), egress::Pending::Absent));
        }
        let mut capacity = None;
        let measure = Tracker::begin();
        let mut output_slot = std::mem::MaybeUninit::uninit();
        let zero = match write::raw::Output::try_prefix(&mut conn, driver, &mut output_slot) {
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
        let mut output_slot = std::mem::MaybeUninit::uninit();
        let sent = match write::raw::Output::try_prefix(&mut conn, driver, &mut output_slot) {
            Ok(mut output) => {
                output.get_mut().header().write_byte(b'Z').unwrap();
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
