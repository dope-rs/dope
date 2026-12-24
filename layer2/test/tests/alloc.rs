use dope_test::alloc;

#[global_allocator]
static ALLOC: alloc::Tracker = alloc::Tracker;

#[test]
fn counts() {
    use dope_test::alloc::Activity;
    let span = alloc::Span::begin();
    let mut bytes = Vec::<u8>::with_capacity(10);
    bytes.reserve_exact(20);
    drop(bytes);
    let usage = Activity {
        allocs: 2,
        bytes: 30,
        frees: 2,
        released: 30,
    };
    assert_eq!(span.finish(), usage);
    alloc::Span::begin().zero();
}

#[test]
#[should_panic = "(1, 3)"]
fn zero() {
    let span = alloc::Span::begin();
    let _one = Vec::<u8>::with_capacity(3);
    span.zero();
}

#[test]
fn refusal() {
    use std::num::NonZero;
    let mut bytes = [const { Vec::<u8>::new() }; 3];
    let guard = alloc::Refusal::after(1);
    assert!(bytes[0].try_reserve_exact(8).is_ok());
    assert_eq!(guard.take(), None);
    assert!(bytes[1].try_reserve_exact(9).is_err());
    assert!(bytes[1].try_reserve_exact(9).is_ok(), "refused once");
    assert_eq!(guard.take(), NonZero::new(9));
    assert_eq!(guard.take(), None);
    drop(guard);
    drop(alloc::Refusal::after(0));
    assert!(bytes[2].try_reserve_exact(1).is_ok(), "over with its guard");
}

#[test]
fn second() {
    use std::panic::catch_unwind;
    let first = alloc::Refusal::after(0);
    let second = catch_unwind(|| drop(alloc::Refusal::after(0)));
    drop(first);
    let cause = second.err();
    let text = cause.as_ref().and_then(|cause| cause.downcast_ref());
    assert_eq!(text, Some(&"one refusal at a time"));
}

#[test]
fn thread() {
    use std::{sync::Barrier, thread::scope};
    let turn = Barrier::new(2);
    scope(|scope| {
        let other = scope.spawn(|| {
            turn.wait();
            turn.wait();
            let bytes = Vec::<u8>::with_capacity(100);
            turn.wait();
            bytes.capacity()
        });
        turn.wait();
        let guard = alloc::Refusal::after(0);
        let span = alloc::Span::begin();
        turn.wait();
        turn.wait();
        span.zero();
        assert_eq!(guard.take(), None);
        drop(guard);
        assert_eq!(other.join().expect("other"), 100);
    });
}
