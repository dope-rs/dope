use crate::common;
use dope::queue;
use std::ptr;

#[test]
fn touched() {
    common::run(|ring, net, mut test| {
        let base = test.front.input().rest().as_mut_ptr().expose_provenance();
        let _ = test
            .front
            .submit(ring.room::<queue::One>().expect("send"), test.slot);
        common::enter(ring);
        // SAFETY: first of three live bytes before the single threaded peer reads them
        unsafe { ptr::with_exposed_provenance_mut::<u8>(base).write(b'z') };
        assert_eq!(net.at(1).sent(3), b"zbc");
    });
}

#[test]
fn spoilt() {
    use crate::SPOILT;
    let mut room = common::run(|ring, net, mut test| {
        use dope::queue::Zero;
        use dope_test::play::What;
        let base = test.tail.space().rest().as_mut_ptr().expose_provenance();
        let _ = test
            .tail
            .submit(ring.room::<queue::One>().expect("recv"), test.slot);
        common::enter(ring);
        assert_eq!(net.log(), [What::Recv]);
        assert!(ring.batch::<Zero>().front().is_none());
        // SAFETY: first byte of the live tail between submission and close on this thread
        unsafe { ptr::with_exposed_provenance_mut::<u8>(base).write(0) };
    });
    assert_eq!(room.bytes()[3], SPOILT);
}

/// remount with the rings kept on this thread after an unfinished receive
#[test]
fn kept() {
    for _ in 0..1000 {
        spoilt();
    }
}
