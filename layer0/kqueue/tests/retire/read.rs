use std::{num::NonZeroUsize, time::Duration};

use dope_core::driver::{life::native::Context, route::SLOT_BITS};
use dope_kqueue::{
    Backend,
    reactor::{
        input,
        ready::{Poll as _, delivery},
        watch,
    },
    ring::Slot,
    store::table,
    table::{
        Files as _,
        change::{Changes as _, Interest as _},
        registry::Query,
    },
};
use dope_sys::{
    Errno,
    engine::{
        Port as _, Queue as _,
        admit::{self, Service as _},
    },
    io::reactor::{
        complete::{Parts, Queue as _, Token as _},
        event::kind,
        ready::Fault,
        submit::{Control as _, Target as _},
    },
    ring::cqe::{flags::Flags, outcome::Outcome},
    table::{
        closed,
        token::{Codec as _, Encoded, host::Context as _},
    },
};
use o3::mem::quota;

use crate::common::{
    Failure, Native,
    cancel::{self, Event, pending::Pending},
    slots::{
        Slots,
        inputs::{Layout, Physical},
    },
    socket::try_pair,
};

type Files = table::Files<Slots>;
type Poll = watch::Poll<Slots, Failure>;

#[test]
fn full_keeps_owner() {
    let (mut owner, mut peer, target, _) = Native::try_reading().expect("read");
    let ring = &mut owner.ring;
    let filler = Encoded::<Context>::prepare();
    ring.try_push(&[Backend::nop(filler)]).expect("fill queue");
    assert!(matches!(ring.try_one(), Err(admit::Error::Full(_))));
    assert_eq!(
        ring.pop().expect("original completion").raw.into_parts(),
        Parts::new(filler, Outcome::new(0), Flags::new(0))
    );
    ring.commit().expect("install retained interest");
    peer.write_all(b"x").expect("peer write");
    ring.try_wait(Some(Duration::from_secs(5)))
        .expect("readable");
    assert!(owner.receive(target).expect("original receive").is_none());
    assert!(owner.ring.pop().is_none());
}

#[test]
fn poll_keeps_owner() {
    let (mut owner, _peer, target, cancel) = Native::try_reading().expect("read");
    let ring = &mut owner.ring;
    let empty = Slot::from_le([1, 0, 0]);
    let fault = admit::Error::Rejected(Fault::Missing(Errno::BAD_DESCRIPTOR));
    assert_eq!(
        ring.try_retire(empty, Backend::close(empty, cancel)).err(),
        Some(fault)
    );
    assert_eq!(ring.try_one().err(), Some(fault));
    assert!(ring.pop().is_none());
    assert_eq!(ring.retire(), None);
    assert_eq!(
        ring.pop().expect("retained read").raw.into_parts(),
        Parts::new(target, Outcome::from_error(Errno::CANCELED), Flags::new(0))
    );
    assert!(ring.pop().is_none());
}

#[test]
fn stale_completes() {
    let mut pending = Pending::try_new().expect("pending fixture");
    assert!(matches!(
        pending.files.close(Physical::at::<1>()),
        closed::File::Closed(Ok(()))
    ));
    let key = NonZeroUsize::MIN;
    pending
        .reads
        .occupied(key)
        .expect("stale read")
        .cancel(&mut pending.files)
        .expect("stale owner retires");
    assert!(pending.reads.get(Query::Echo(key)).is_none());
    assert!(pending.files.changes().is_empty());
}

#[test]
fn matches_key() {
    let (mut owner, _peer, target, cancel) = Native::try_reading().expect("read");
    let ring = &mut owner.ring;
    let key = Context::read_key(target.encode()).expect("read key");
    let other = Context::read_key(2 << SLOT_BITS).expect("other generation");
    for absent in [
        Encoded::flight(other),
        Encoded::issued(key, kind::Native::Accept),
    ] {
        ring.try_one()
            .expect("cancel vacancy")
            .cancel::<false>(absent, cancel)
            .expect("absent");
        assert_eq!(
            ring.pop().expect("missing target").raw.into_parts(),
            Parts::new(cancel, Outcome::from_error(Errno::NOT_FOUND), Flags::new(0))
        );
    }
    ring.try_one()
        .expect("cancel vacancy")
        .cancel::<false>(target, cancel)
        .expect("original read");
    assert_eq!(
        ring.pop().expect("original terminal").raw.into_parts(),
        Parts::new(target, Outcome::from_error(Errno::CANCELED), Flags::new(0))
    );
}

#[test]
fn cancels_unpublished_full() {
    let (mut owner, _peer, target, cancel) = Native::try_reading().expect("read");
    let ring = &mut owner.ring;
    ring.try_one()
        .expect("cancel vacancy")
        .cancel::<false>(target, cancel)
        .expect("pending read");
    assert!(matches!(ring.try_one(), Err(admit::Error::Full(_))));
    let budget = quota::Ledger::<()>::new(1);
    ring.enter_turn(Some(Duration::ZERO), true, &budget)
        .expect("delete unpublished filter");
    assert!(ring.is_empty());
    assert_eq!(budget.remaining(), 0);
    assert_eq!(
        ring.pop().expect("canceled terminal").raw.into_parts(),
        Parts::new(target, Outcome::from_error(Errno::CANCELED), Flags::new(0))
    );
    assert!(ring.pop().is_none());
}

#[test]
fn cancels_persistent_read() {
    let mut pending = Pending::try_new().expect("pending fixture");
    let source = quota::Ledger::<()>::new(2);
    let mut budget = source.lease_up::<()>(usize::MAX);
    let mut storage = Poll::storage();
    let _ = pending
        .poll
        .wait(
            &mut pending.files,
            &mut storage,
            0,
            Some(Duration::ZERO),
            &mut budget,
        )
        .expect("install persistent dispatch filter");
    pending
        .reads
        .occupied(NonZeroUsize::MIN)
        .expect("first read")
        .cancel(&mut pending.files)
        .expect("retire first read");
    let next = NonZeroUsize::MIN.saturating_add(1);
    input::Arm::<cancel::Context, Event, Poll>::new(
        &mut pending.files,
        &mut pending.reads,
        &mut pending.poll,
    )
    .recv(
        next,
        Physical::at::<1>(),
        pending.queue.vacant().expect("replacement admission"),
    );
    pending
        .reads
        .occupied(next)
        .expect("replacement read")
        .cancel(&mut pending.files)
        .expect("retire replacement");
    let _ = pending
        .poll
        .wait(
            &mut pending.files,
            &mut storage,
            0,
            Some(Duration::ZERO),
            &mut budget,
        )
        .expect("remove the previously installed filter");
    pending.peer.write_all(b"x").expect("peer write");
    assert!(
        pending
            .poll
            .wait(
                &mut pending.files,
                &mut storage,
                1,
                Some(Duration::ZERO),
                &mut budget,
            )
            .expect("no canceled generation remains registered")
            .next()
            .is_none()
    );
    assert!(pending.reads.get(Query::Echo(next)).is_none());
}

#[test]
fn receipts_keep_readiness() {
    use delivery::Event as _;

    let mut files = Files::try_new(Layout).expect("file table");
    let mut poll = Poll::try_new().expect("reactor owner");
    let (handle, _peer) = try_pair().expect("first socket");
    files
        .install(Physical::at::<0>(), handle)
        .expect("first owner");
    files
        .try_read(Physical::at::<0>())
        .expect("absent first filter")
        .delete();
    let (handle, mut peer) = try_pair().expect("second socket");
    files
        .install(Physical::at::<1>(), handle)
        .expect("second owner");
    let key = NonZeroUsize::MIN.saturating_add(1);
    files
        .try_read(Physical::at::<1>())
        .expect("second interest")
        .arm(libc::EV_ADD | libc::EV_DISPATCH, key);
    peer.write_all(b"x").expect("second peer write");
    let source = quota::Ledger::<()>::new(2);
    let mut budget = source.lease_up::<()>(usize::MAX);
    let mut storage = Poll::storage();
    assert!(
        poll.wait(
            &mut files,
            &mut storage,
            0,
            Some(Duration::ZERO),
            &mut budget,
        )
        .expect("mixed changes preserve pending readiness")
        .next()
        .is_none()
    );
    assert_eq!(*budget.item(), 0);
    let mut events = poll
        .wait(
            &mut files,
            &mut storage,
            1,
            Some(Duration::ZERO),
            &mut budget,
        )
        .expect("retained readiness");
    assert_eq!(events.next().expect("second readiness").data(), key.get());
    assert!(events.next().is_none());
    assert!(files.changes().is_empty());
}
