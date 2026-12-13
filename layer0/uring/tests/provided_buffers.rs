pub mod common;

use std::mem;

use dope_sys::{
    io::{Close as _, Retry},
    memory::{
        Receive,
        buffer::canary::{Failure, Storage},
    },
    probe::receive::{self, Corrupt, Mode},
    ring::cqe::flags::Buffer,
};
use dope_uring::reactor::buffers::{self, probe::Canary};
use o3::{base::num::bounded, buffer::bytes::bounded::MAX};

type Len = bounded::raw::U32<0, { MAX as u32 }>;
type Mappings = <<Canary<Receive> as Storage>::State as Retry>::Owner;

#[test]
fn completion_retains_slot() {
    let mut owner = Canary::try_with(Receive::fixed::<3, 16>()).expect("populated ring");
    let mut invalid = Buffer::ZERO;
    invalid.advance();
    invalid.advance();
    invalid.advance();
    assert_eq!(owner.select(invalid).err(), Some(invalid));
    let slot = owner.select(Buffer::ZERO).expect("selected slot");
    let (actual, capacity) = slot
        .bytes(Len::exact::<17>())
        .err()
        .expect("oversized completion");
    assert_eq!((actual.get(), capacity.get()), (17, 16));
    assert_eq!(slot.bytes(Len::exact::<4>()).expect("live prefix"), &[0; 4]);
    slot.release();
    assert!(Mappings::from(owner).try_close().is_ok());
}

#[test]
fn canary_returns_slot() {
    assert_eq!(mem::size_of::<Canary<Receive>>(), 64);
    let mut canary = Canary::<Receive>::new().expect("canary");
    let mut invalid = Buffer::ZERO;
    invalid.advance();
    invalid.advance();
    let result = canary.inspect(invalid, Len::exact::<0>(), Mode::Data, &[]);
    assert!(matches!(result, Err(Failure::Index(index)) if index == invalid));
    let capacity = Receive::CANARY;
    let overflow = Len::new(capacity.get() + 1).expect("oversized length");
    let result = canary.inspect(Buffer::ZERO, overflow, Mode::Data, &[]);
    assert!(
        matches!(result, Err(Failure::Length { actual, capacity: limit })
        if actual == overflow && limit == capacity)
    );
    let result = canary.inspect(Buffer::ZERO, Len::exact::<4>(), Mode::Data, &[1; 4]);
    assert!(matches!(
        result,
        Err(Failure::Inspect(receive::Failure::Payload(Corrupt)))
    ));
    assert!(
        canary
            .inspect(Buffer::ZERO, Len::exact::<4>(), Mode::Data, &[0; 4])
            .is_ok()
    );
    assert!(Mappings::from(canary).try_close().is_ok());
}

#[test]
fn metadata_population() {
    use dope::runtime::process;
    use dope_sys::memory::{
        Error,
        buffer::provided::{Context as _, Failure as _, Open as _, Producer as _},
    };
    use dope_sys::thread::Join;

    use crate::common::{cleanup::schedule::Failure, ring::seccomp::Filter};

    type Context = buffers::Context<Receive>;
    type Producer = buffers::Producer<Receive>;

    Join::scope(
        || {
            let context = Context::new(Receive::fixed::<2, 16>()).expect("payload population");
            Filter::Populate
                .install()
                .expect("thread-local population filter");
            for (context, expected) in [(Some(context), 32), (None, 48)] {
                let (reported, failures) = Failure::try_inject(|| {
                    let failure = match context {
                        Some(context) => Producer::new(&context)
                            .err()
                            .expect("metadata population failure")
                            .close(context),
                        None => Context::new(Receive::fixed::<3, 16>())
                            .err()
                            .expect("payload population failure"),
                    };
                    let (primary, cleanup) = failure.into_parts();
                    assert!(matches!(primary, Error::Populate { bytes, cause }
                        if bytes.get() == expected && cause.code().get() == libc::ENOMEM));
                    let state = cleanup.expect("mapping retained");
                    let (owner, first) = state.recover().into_parts();
                    let (owner, second) = owner
                        .try_close()
                        .err()
                        .expect("second unmap failure")
                        .recover()
                        .into_parts();
                    assert!(owner.try_close().is_ok());
                    [first, second]
                })
                .expect("two cleanup failures");
                assert_eq!(failures[0].length, expected);
                assert_eq!(reported.map(Failure::try_from), failures.map(Ok));
            }
        },
        process::STACK,
        |join| join.finish(),
    )
    .expect("population cleanup remains on its owning thread");
}
