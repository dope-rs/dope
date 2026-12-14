use std::mem;

use dope_sys::{
    io::{Close as _, Retry},
    memory::{Receive, buffer::canary::Failure},
    probe::receive::{self, Corrupt, Mode},
    ring::cqe::flags::Buffer,
};
use dope_uring::reactor::buffers::{self, cleanup::Pending, probe::Canary};
use o3::{base::num::bounded, buffer::bytes::bounded::MAX};

type Len = bounded::raw::U32<0, { MAX as u32 }>;

#[test]
fn keeps_slot() {
    let mut owner = Canary::try_new(Receive::fixed::<3, 16>()).expect("populated ring");
    let invalid = Buffer(3);
    assert_eq!(owner.select(invalid).err(), Some(invalid));
    let slot = owner.select(Buffer(0)).expect("selected slot");
    let (actual, capacity) = slot
        .bytes(Len::exact::<17>())
        .err()
        .expect("oversized completion");
    assert_eq!((actual.get(), capacity.get()), (17, 16));
    assert_eq!(slot.bytes(Len::exact::<4>()).expect("live prefix"), &[0; 4]);
    slot.release();
    assert!(Pending::from(owner).try_close().is_ok());
}

#[test]
fn free_slot() {
    assert_eq!(mem::size_of::<Canary>(), 64);
    let mut canary = Canary::try_new(Receive::PROBE).expect("canary");
    let invalid = Buffer(2);
    let result = canary.inspect(invalid, Len::exact::<0>(), Mode::Data, &[]);
    assert!(matches!(result, Err(Failure::Index(index)) if index == invalid));
    let capacity = Receive::CANARY;
    let overflow = Len::new(capacity.get() + 1).expect("oversized length");
    let result = canary.inspect(Buffer(0), overflow, Mode::Data, &[]);
    assert!(
        matches!(result, Err(Failure::Length { actual, capacity: limit })
        if actual == overflow && limit == capacity)
    );
    let result = canary.inspect(Buffer(0), Len::exact::<4>(), Mode::Data, &[1; 4]);
    assert!(matches!(
        result,
        Err(Failure::Inspect(receive::Failure::Payload(Corrupt)))
    ));
    assert!(
        canary
            .inspect(Buffer(0), Len::exact::<4>(), Mode::Data, &[0; 4])
            .is_ok()
    );
    assert!(Pending::from(canary).try_close().is_ok());
}

#[test]
fn populate_map() {
    use dope::runtime::process;
    use dope_sys::memory::Error;
    use dope_sys::thread::Join;

    use crate::common::{cleanup::schedule::Failure, ring::seccomp::Filter};

    use buffers::Context;

    Join::scope(
        || {
            let context = Context::try_new(Receive::fixed::<2, 16>()).expect("payload population");
            Filter::Populate
                .install()
                .expect("thread-local population filter");
            for (context, expected) in [(Some(context), 32), (None, 48)] {
                let (reported, failures) = Failure::try_inject(|| {
                    let failure = match context {
                        Some(context) => Canary::try_from(context)
                            .err()
                            .expect("metadata population failure"),
                        None => Context::try_new(Receive::fixed::<3, 16>())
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
