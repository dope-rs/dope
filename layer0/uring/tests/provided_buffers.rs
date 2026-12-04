pub mod common;

use std::mem;

use dope_sys::memory::{
    self,
    buffer::{self, Index as _, provided},
};
use dope_uring::Backend;

type Buffer = <Backend as provided::Source>::Index;

#[test]
fn completion_retains_slot() {
    use o3::{base::num::bounded, buffer::bytes::bounded::MAX};

    use crate::common::storage::Layout;
    type Len = bounded::raw::U32<0, { MAX as u32 }>;
    use dope_sys::{
        io::Close as _,
        memory::buffer::{
            provided::{self, Context as _, Producer as _},
            raw::{Context as _, Pending as _, Token as _},
        },
    };
    use dope_uring::Backend;

    type Context = <Backend as provided::Source>::Context<Layout>;
    type Producer = <Backend as provided::Source>::Producer<Layout>;

    let context = Context::new(Layout::fixed::<3, 16>()).expect("populated payload");
    let mut producer = Producer::new(&context).expect("ring mapping");

    let zero = Buffer::ZERO;
    let mut invalid = zero;
    invalid.advance();
    invalid.advance();
    invalid.advance();
    // SAFETY: this emulates a CQE; rejection must not create an owner.
    assert!(unsafe { buffer::raw::Select::select(&producer, invalid) }.is_err());
    // SAFETY: this emulates the first CQE transferring slot zero once.
    let pending = unsafe { buffer::raw::Select::select(&producer, zero) }.expect("selected slot");
    let (pending, actual, limit) = pending
        .try_complete(Len::exact::<17>())
        .err()
        .expect("oversized completion");
    assert_eq!(actual.get(), 17);
    assert_eq!(limit.get(), 16);
    assert!(pending.index() == zero);
    let done = pending
        .try_complete(Len::exact::<4>())
        .expect("live prefix");
    // SAFETY: this token was selected from the producer created for context;
    // its four-byte completion is initialized and remains uniquely retained.
    assert_eq!(unsafe { context.bytes(&done) }, &[0; 4]);
    // SAFETY: the completed token retains this producer's slot; its borrow has ended.
    unsafe { memory::raw::Release::release(&mut producer, done) };
    producer.flush();
    assert!(producer.try_close().is_ok());
    assert!(context.try_close().is_ok());
}

#[test]
fn canary_retains_scalar() {
    use o3::{base::num::bounded, buffer::bytes::bounded::MAX};

    use crate::common::storage::Layout;
    type Len = bounded::raw::U32<0, { MAX as u32 }>;
    use dope_sys::{
        io::Close as _,
        memory::buffer::{
            Index as _,
            canary::{Failure, raw::Storage as _},
            provided,
        },
    };
    use dope_uring::Backend;

    type Canary = <Backend as provided::Source>::Canary<Layout>;
    type Index = <Backend as provided::Source>::Index;

    assert_eq!(mem::size_of::<Canary>(), 64);
    let mut first = Canary::new().expect("first canary");
    let mut second = Canary::new().expect("second canary");
    // SAFETY: neither owner has been registered or borrowed by the kernel.
    let address = unsafe { first.option() } as *const libc::c_int;
    mem::swap(&mut first, &mut second);
    // SAFETY: moving the owner retains its exclusive stable scalar mapping.
    assert_eq!(unsafe { second.option() } as *const libc::c_int, address);

    let mut invalid = Index::ZERO;
    invalid.advance();
    invalid.advance();
    // SAFETY: this emulates an invalid CQE and cannot transfer any valid slot.
    let result = unsafe { second.inspect(invalid, Len::exact::<0>(), |_| Ok::<_, u8>(())) };
    assert!(matches!(result, Err(Failure::Index(index)) if index == invalid));

    let capacity = Layout::CANARY.get() as usize;
    let overflow = Len::new((capacity + 1) as u32).expect("oversized length");
    // SAFETY: this emulates one unique slot-zero CQE; rejection returns the slot.
    let result = unsafe { second.inspect(Index::ZERO, overflow, |_| Ok::<_, u8>(())) };
    assert!(
        matches!(result, Err(Failure::Length { actual, capacity: limit })
        if actual == overflow && limit.get() as usize == capacity)
    );

    // SAFETY: the preceding rejection returned this slot before its next CQE.
    let result = unsafe {
        second.inspect(Index::ZERO, Len::exact::<4>(), |bytes| {
            assert_eq!(bytes, &1_i32.to_ne_bytes());
            Err::<(), _>(7_u8)
        })
    };
    assert!(matches!(result, Err(Failure::Inspect(7))));
    // SAFETY: an inspector error also returns the slot before its next CQE.
    assert!(unsafe { second.inspect(Index::ZERO, Len::exact::<4>(), |_| Ok::<_, u8>(())) }.is_ok());
    assert!(first.try_close().is_ok());
    assert!(second.try_close().is_ok());
}

#[test]
fn metadata_population() {
    use dope::{core::platform::thread::Join, runtime::process};
    use dope_sys::{
        io::{Close as _, Retry as _},
        memory::{
            Error,
            buffer::provided::{Context as _, Failure as _, Open as _, Producer as _},
        },
    };

    use crate::common::{cleanup::schedule::Failure, ring::seccomp::Filter, storage::Layout};

    type Context = <Backend as provided::Source>::Context<Layout>;
    type Producer = <Backend as provided::Source>::Producer<Layout>;

    Join::scope(
        || {
            let context = Context::new(Layout::fixed::<2, 16>()).expect("payload population");
            Filter::Populate
                .install()
                .expect("thread-local population filter");
            let failures = Failure::try_inject(|| {
                let error = Producer::new(&context)
                    .err()
                    .expect("metadata population failure");
                let (primary, cleanup) = error.close(context).into_parts();
                assert!(matches!(primary, Error::Populate { bytes, cause }
                if bytes.get() == 32 && cause.code().get() == libc::ENOMEM));
                let state = cleanup.expect("metadata and context retained");
                let (owner, first) = state.recover().into_parts();
                assert!(matches!(first, Error::Unmap { cause, .. }
                if cause.code().get() == libc::ENOMEM));
                let state = owner.try_close().err().expect("second unmap failure");
                let (owner, second) = state.recover().into_parts();
                assert!(matches!(second, Error::Unmap { cause, .. }
                if cause.code().get() == libc::EAGAIN));
                assert!(owner.try_close().is_ok());
            })
            .expect("two metadata cleanup failures");
            assert_eq!(failures[0].address, failures[1].address);
            assert_eq!(failures[0].length, 32);
            assert_eq!(failures[0].length, failures[1].length);
        },
        process::STACK,
        |join| join.finish(),
    )
    .expect("population cleanup remains on its owning thread");
}
