use o3::buffer::write::Sink as _;
use std::{cell::Cell, convert, pin::Pin, rc::Rc};

use dope_core::{
    driver::{self, route},
    io::transfer,
    random::Seed,
};
use dope_manifold::{
    app::{receive, receive::Outcome},
    network::listener::{
        conn::{self, write},
        handler::{self, Application, failures, retire, send},
    },
};
use dope_manifold::network::connection::egress;
use dope_manifold::network::wire::Identity;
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
        conn: &mut conn::Ctx<'_, '_, 'd, ID, Identity, resident::Shared<'d>, (), egress::exec::Fallible>,
        driver: &mut driver::Context<'_, 'd>,
    ) {
        while *state < 3 {
            let commits = self.commits.clone();
            let mut callback = None;
            let result = if self.changed.replace(false) {
                let mut place = std::mem::MaybeUninit::uninit();
                let value = o3::mem::slot::Vacant::new(&mut place)
                    .insert((egress::NonEmpty::from_array(b"C"), ()));
                match conn.admit(value, driver) {
                    Ok(()) => {
                        callback = Some(*state);
                        *state += 1;
                        commits.set(commits.get() + 1);
                        conn.close_after();
                        Ok(())
                    }
                    Err(rejected) => match rejected.into_parts().1 {
                        write::body::Error::Deferred(cause) => Err(write::error::Admission::Deferred(cause)),
                        write::body::Error::Closed => Err(write::error::Admission::Closed),
                        write::body::Error::Rejected(cause) => Err(write::error::Admission::Rejected(cause)),
                        write::body::Error::Unavailable(cause) => Err(write::error::Admission::Rejected(
                            write::Reject::Geometry(egress::reserve::error::Full::Reserve(cause)),
                        )),
                    },
                }
            } else {
                let mut output_slot = std::mem::MaybeUninit::uninit();
                match conn.try_prefix(driver, &mut output_slot) {
                    Ok(mut output) => {
                        let mut prefix = output.get_mut().header();
                        prefix.write_byte(b'A' + *state).unwrap();
                        *state += 1;
                        commits.set(commits.get() + 1);
                        write::Output::finish(output, write::End::Open);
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

impl<'d, ID: route::Identity> Application<'d, ID> for Wake {
    type Conn = u8;
    type Build = convert::Infallible;
    type Wire = Identity;
    type WireFailure = failures::Close;
    type Retirement = retire::Close;
    type Egress = resident::Shared<'d>;
    type EgressTag = ();
    type EgressMode = egress::exec::Fallible;
    type Input = receive::Borrowed;
    type Send = send::Silent;

    fn build_failed(self: Pin<&mut Self>, cause: Self::Build) {
        match cause {}
    }

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<Self::Conn, Self::Build> {
        Ok(0)
    }

    fn activate<'e>(
        self: Pin<&mut Self>,
        state: &mut u8,
        mut conn: conn::Ctx<'e, '_, 'd, ID, Identity, resident::Shared<'d>, (), Self::EgressMode>,
        driver: &mut driver::Context<'_, 'd>,
    ) {
        let this = self.get_mut();
        this.wakes.set(this.wakes.get() + 1);
        this.drain(state, &mut conn, driver);
    }

    fn close(self: Pin<&mut Self>, state: &mut u8, _: conn::Id<'d, ID>) {
        self.get_mut().gate.hit();
    }
}

impl<'d, ID: route::Identity> handler::Borrowed<'d, ID> for Wake {
    fn chunk<R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut u8,
        mut conn: conn::Ctx<'_, '_, 'd, ID, Identity, resident::Shared<'d>, (), Self::EgressMode>,
        chunk: R,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Outcome {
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

impl<'d, ID: route::Identity> Application<'d, ID> for Zero {
    type Conn = ();
    type Build = convert::Infallible;
    type Wire = Identity;
    type WireFailure = failures::Close;
    type Retirement = retire::Close;
    type Egress = segments::Chain<resident::Shared<'d>>;
    type EgressTag = ();
    type EgressMode = egress::exec::Guaranteed<bound::AtMost<0>>;
    type Input = receive::Borrowed;
    type Send = send::Silent;

    fn build_failed(self: Pin<&mut Self>, cause: Self::Build) {
        match cause {}
    }

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<Self::Conn, Self::Build> {
        Ok(())
    }

    fn close(self: Pin<&mut Self>, _: &mut (), _: conn::Id<'d, ID>) {
        self.get_mut().gate.hit();
    }
}

impl<'d, ID: route::Identity> handler::Borrowed<'d, ID> for Zero {
    fn chunk<R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut (),
        mut conn: conn::Ctx<'_, '_, 'd, ID, Identity, Self::Egress, (), Self::EgressMode>,
        chunk: R,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Outcome {
        let before = conn.work().remaining();
        let pool = segments::Pool::try_new(segments::Plan {
            segments: transfer::MAX_BYTES / QUEUED_BODY.len() + 1,
            chains: 1,
        }).expect("segment pool");
        for extra in [0, 1] {
            let mut chain = pool.try_chain().expect("body chain");
            let mut remaining = transfer::MAX_BYTES + extra;
            while remaining != 0 {
                let len = remaining.min(QUEUED_BODY.len());
                chain.try_push(resident::Shared::from(&QUEUED_BODY[..len]))
                    .map_err(|error| error.into_parts().1).expect("body segment");
                remaining -= len;
            }
            let mut output_slot = std::mem::MaybeUninit::uninit();
            let mut output = conn.try_output(driver, &mut output_slot).expect("output admission");
            output.get_mut().header().write_byte(b'X').expect("prefix capacity");
            let cause = write::Output::try_publish(
                write::Output::stage(output, chain), (), write::End::Open,
            ).expect_err("oversized publication");
            assert!(matches!((extra, cause),
                (0, write::body::Failure::Mismatch(write::error::Cause::Wire(dope_net::link::egress::WireError::Total(cause))))
                | (1, write::body::Failure::Mismatch(write::error::Cause::Payload(dope_net::link::egress::load::Error::Transfer(cause))))
                if cause.actual() == transfer::MAX_BYTES + 1
            ));
            assert!(pool.is_idle());
            assert_eq!(conn.work().remaining(), before);
            assert!(matches!(conn.pending_output(), egress::Pending::Absent));
        }
        let mut capacity = None;
        let measure = Tracker::begin();
        let mut output_slot = std::mem::MaybeUninit::uninit();
        let zero = match conn.try_prefix(driver, &mut output_slot) {
            Ok(mut output) => {
                capacity = Some(output.get_mut().header().remaining());
                write::Output::finish(output, write::End::Open);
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
            pending: conn.pending_output(),
        };
        let measure = Tracker::begin();
        let mut output_slot = std::mem::MaybeUninit::uninit();
        let sent = match conn.try_prefix(driver, &mut output_slot) {
            Ok(mut output) => {
                output.get_mut().header().write_byte(b'Z').unwrap();
                write::Output::finish(output, write::End::Close);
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
