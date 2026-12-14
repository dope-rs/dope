use crate::Entry;
use crate::common::slots::inputs::Layout;

use crate::common::slots::Slots;
use dope_kqueue::reactor::watch;
use dope_kqueue::store::table;

use std::{array, iter, num::NonZeroUsize, os::fd::AsRawFd as _, time::Duration};

use dope_kqueue::reactor::input;
use dope_kqueue::{reactor::ready::Failures, table::change::Batch as _};
use dope_sys::{
    Errno,
    io::{reactor::ready, socket::accept},
    table::{change, registry},
};
use o3::{depot::map::Plan, mem::quota};

use crate::common::{
    Failure, Native,
    cancel::{
        Context, Event,
        pending::{Pending, insert, received},
    },
    slots::inputs::Physical,
};

type Files = table::Files<Slots>;
type Poll = watch::Poll<Slots, Failure>;

use dope_kqueue::{
    reactor::input::sealed::registry::{Kind, Query, Reads},
    store::change::Id,
};
type Arm<'a> = input::Arm<'a, Context, Event, Failure>;

#[test]
fn keep_cause() {
    for cause in [
        registry::Failure::Slot,
        registry::Failure::TargetOccupied,
        registry::Failure::TargetFull,
        registry::Failure::FileOccupied,
    ] {
        let mut pending = Pending::try_new().expect("pending fixture");
        let key = if cause == registry::Failure::TargetOccupied {
            NonZeroUsize::MIN
        } else {
            NonZeroUsize::MIN.saturating_add(2)
        };
        if cause == registry::Failure::Slot {
            pending.reads = Reads::<Context>::try_new(Plan::fixed::<1>()).expect("short registry");
        } else if cause == registry::Failure::TargetFull {
            let id = Id::new(Physical::at::<0>(), pending.peer.as_raw_fd());
            assert!(
                insert(
                    &mut pending.reads,
                    Entry::new(id, NonZeroUsize::MIN.saturating_add(1), Kind::Recv),
                )
                .is_ok()
            );
        }
        let before = pending.reads.files().collect::<Vec<_>>();
        Arm::new(&mut pending.files, &mut pending.reads, &mut pending.poll).accept_many(
            key,
            Physical::at::<1>(),
            pending.queue.vacant().expect("completion vacancy"),
        );
        let event = Event::try_emit(pending.queue.pop_front().expect("registration failure"))
            .expect("emitted terminal");
        assert_eq!(event.key, key);
        assert!(!event.more);
        assert!(
            matches!(event.result, Err(accept::Error::Registration(actual)) if actual == cause)
        );
        assert!(pending.queue.entries().is_empty());
        assert_eq!(pending.reads.files().collect::<Vec<_>>(), before);
    }
}

#[test]
fn undo_del() {
    let mut pending = Pending::try_new().expect("pending fixture");
    let mut reads = Reads::<Context>::try_new(Plan::fixed::<4>()).expect("registry storage");
    let file = pending
        .files
        .raw(Physical::at::<1>())
        .expect("owned descriptor");
    let key = NonZeroUsize::MIN;
    let id = Id::new(Physical::at::<1>(), file);
    assert!(
        matches!(insert(&mut reads, Entry::new(id,key,Kind::Recv)), Ok(actual) if actual == key)
    );
    {
        let entries = reads.files().map(|id| (id, change::Filter::Read));
        let write = (
            Id::new(Physical::at::<3>(), pending.peer.as_raw_fd()),
            change::Filter::Write,
        );
        let result = pending.files.try_delete(entries.chain(iter::once(write)));
        assert!(matches!(
            &result,
            Err(error)
            if error.into_parts() == (Physical::at::<3>().index(), change::Filter::Write)
        ));
    }
    assert_eq!(received(&mut reads, key), Some(id));
    let tail = pending.files.edit().tail(8);
    assert_eq!(tail.as_slice().len(), 1);
    assert_eq!(tail.as_slice()[0].flags, libc::EV_ADD | libc::EV_DISPATCH);
    assert_eq!({ tail.as_slice()[0].ident }, file as libc::uintptr_t);
    drop(tail);
    assert!(pending.is_pending());
}

#[test]
fn commit_plan() {
    let mut pending = Pending::try_new().expect("pending fixture");
    let file = pending
        .files
        .raw(Physical::at::<1>())
        .expect("owned descriptor");
    let plan = {
        let entries = [Entry::new(
            Id::new(Physical::at::<1>(), file),
            NonZeroUsize::MIN,
            Kind::Recv,
        )];
        let reads = entries
            .iter()
            .map(|entry| (entry.file(), change::Filter::Read));
        let write = (Id::new(Physical::at::<1>(), file), change::Filter::Write);
        pending
            .files
            .try_delete(reads.chain(iter::repeat_n(write, 2)))
            .expect("complete deletion plan")
    };
    plan.commit();
    let tail = pending.files.edit().tail(8);
    assert_eq!(tail.as_slice().len(), 2);
    for (event, filter) in tail
        .as_slice()
        .iter()
        .zip([libc::EVFILT_WRITE, libc::EVFILT_READ])
    {
        assert_eq!({ event.ident }, file as libc::uintptr_t);
        assert_eq!({ event.filter }, filter);
        assert_eq!({ event.flags }, libc::EV_DELETE);
        assert_eq!({ event.fflags }, 0);
        assert_eq!({ event.data }, 0);
        assert!(event.udata.is_null());
    }
    drop(tail);
    assert!(pending.is_pending());
}

#[test]
fn keep_read() {
    let mut pending = Pending::try_new().expect("pending fixture");
    let mut reads = Reads::<Context>::try_new(Plan::fixed::<4>()).expect("registry storage");
    let raw = pending.peer.as_raw_fd();
    let id = Id::new(Physical::at::<3>(), raw);
    let key = NonZeroUsize::MIN;
    assert!(
        matches!(insert(&mut reads, Entry::new(id,key,Kind::Recv)), Ok(actual) if actual == key)
    );
    let result = reads.remove_fd(raw, &mut pending.files);
    assert_eq!(
        result,
        Err(change::Index::new(
            Physical::at::<3>().index(),
            change::Filter::Read
        ))
    );
    assert_eq!(received(&mut reads, key), Some(id));
    assert!(pending.is_pending());
    assert!(matches!(
        reads.try_vacant(Entry::new(id, key.saturating_add(1), Kind::Recv)),
        Err((_, registry::Failure::FileOccupied))
    ));
}

#[test]
fn keep_id() {
    let mut reads = Reads::<Context>::try_new(Plan::fixed::<4>()).expect("registry");
    let physical = [
        Physical::at::<0>(),
        Physical::at::<1>(),
        Physical::at::<2>(),
        Physical::at::<3>(),
    ];
    let ids = physical.map(|slot| Id::new(slot, 41 + u32::from(slot) as i32));
    let keys = [1, 65, 129, 193].map(|key| NonZeroUsize::new(key).expect("key"));
    let calls =
        array::from_fn::<_, 4, _>(|index| Entry::new(ids[index], keys[index], Kind::Recv).id());
    reads
        .try_vacant(Entry::new(ids[0], keys[0], Kind::Recv))
        .ok()
        .expect("borrowed vacancy");
    for index in 0..4 {
        assert!(matches!(
            insert(&mut reads, Entry::new(ids[index], keys[index],Kind::Recv)),
            Ok(actual) if actual == keys[index]
        ));
    }
    assert!(matches!(
        reads.try_vacant(Entry::new(ids[0], keys[0], Kind::Recv)),
        Err((_, registry::Failure::TargetOccupied))
    ));
    let next = NonZeroUsize::new(257).expect("next key");
    assert!(matches!(
        reads.try_vacant(Entry::new(ids[0], next, Kind::Recv)),
        Err((_, registry::Failure::TargetFull))
    ));
    let stale = Entry::new(ids[0], keys[0], Kind::Message(())).id();
    assert!(reads.occupied(Query::Exact(stale)).is_none());
    assert_eq!(
        reads
            .occupied(Query::Exact(calls[0]))
            .map(|entry| entry.remove().id()),
        Some(calls[0])
    );
    assert!(matches!(
        reads.try_vacant(Entry::new(ids[1], next, Kind::Recv)),
        Err((_, registry::Failure::FileOccupied))
    ));
    assert!(matches!(
        insert(&mut reads, Entry::new(ids[0],keys[0],Kind::Message(()))),
        Ok(actual) if actual == keys[0]
    ));
    assert!(reads.occupied(Query::Exact(calls[0])).is_none());
    assert_eq!(
        reads
            .occupied(Query::Echo(keys[0]))
            .map(|entry| entry.get().id()),
        Some(stale)
    );
    assert_eq!(
        reads
            .occupied(Query::Exact(stale))
            .map(|entry| entry.remove().id()),
        Some(stale)
    );
    for call in &calls[1..] {
        assert_eq!(
            reads
                .occupied(Query::Exact(*call))
                .map(|entry| entry.remove().id()),
            Some(*call)
        );
    }
    assert_eq!(reads.files().count(), 0);
    assert!(reads.occupied(Query::Echo(keys[0])).is_none());
    for index in 0..4 {
        assert!(insert(&mut reads, Entry::new(ids[index], keys[index], Kind::Recv)).is_ok());
        let occupied = reads
            .occupied(Query::Echo(keys[index]))
            .expect("occupied read");
        assert_eq!(occupied.remove().id(), calls[index]);
        assert!(insert(&mut reads, Entry::new(ids[index], keys[index], Kind::Recv)).is_ok());
    }
}

#[test]
fn reuse_fd() {
    let mut pending = Pending::try_new().expect("pending fixture");
    let key = NonZeroUsize::MIN;
    let id = received(&mut pending.reads, key).expect("read");
    assert_eq!(
        pending.reads.remove_fd(id.fd(), &mut pending.files),
        Ok(Some(key))
    );
    assert_eq!(
        pending.reads.remove_fd(id.fd(), &mut pending.files),
        Ok(None)
    );
    assert!(insert(&mut pending.reads, Entry::new(id, key, Kind::Recv)).is_ok());
}

#[test]
fn cancel_recv() {
    use dope_sys::{
        engine::{Port as _, Queue as _, admit::Service as _},
        io::{Close as _, reactor::complete::Parts},
        ring::cqe::{flags::Flags, outcome::Outcome},
    };

    let (mut owner, mut peer, target, cancel) = Native::try_reading().expect("read");
    owner.ring.commit().expect("arm receive");
    for byte in [1, 2] {
        peer.write_all(&[byte]).expect("ready byte");
        owner
            .ring
            .try_wait(Some(Duration::from_secs(5)))
            .expect("readable");
        assert!(owner.receive(target).expect("received byte").is_none());
        let ring = &mut owner.ring;
        if byte == 1 {
            assert_eq!(ring.refresh().expect("retry drained socket").get(), 0);
            ring.commit().expect("rearm receive");
        } else {
            ring.try_one()
                .expect("cancel vacancy")
                .cancel::<false>(target, cancel)
                .expect("cancel queued receive");
            ring.commit().expect("withdraw receive");
            let terminal = ring.pop().expect("canceled receive");
            assert_eq!(
                terminal.raw.into_parts(),
                Parts::new(target, Outcome::from_error(Errno::CANCELED), Flags::new(0))
            );
        }
        assert_eq!(
            ring.try_wait(Some(Duration::MAX)),
            Err(ready::Fault::Queue(ready::Cause::Timeout(Duration::MAX)))
        );
        assert!(ring.pop().is_none());
    }
    owner.ring.try_close().expect("quiescent ring");
}

#[test]
fn fail_revoke() {
    let mut files = Files::try_new(Layout).expect("file table");
    let mut poll = Poll::try_new().expect("reactor owner");
    let id = Id::new(Physical::at::<1>(), -1);
    files
        .edit()
        .interest::<{ libc::EVFILT_READ }>(id)
        .expect("read cell")
        .arm(libc::EV_ADD, NonZeroUsize::MIN);
    files
        .edit()
        .interest::<{ libc::EVFILT_WRITE }>(id)
        .expect("write cell")
        .arm(libc::EV_ADD, NonZeroUsize::MIN);
    let write = Failure::Revoke {
        fd: usize::MAX,
        filter: change::Filter::Write,
        errno: Errno::BAD_DESCRIPTOR,
    };
    let read = Failure::Revoke {
        fd: usize::MAX,
        filter: change::Filter::Read,
        errno: Errno::BAD_DESCRIPTOR,
    };
    assert!(
        matches!(poll.revoke(&mut files), Err(Failures { first, rest })
        if first == write && rest.into_iter().flatten().eq([read]))
    );
    assert_eq!(files.changes().len(), 2);
    assert_eq!(poll.check(), Err(write));
    assert!(
        matches!(poll.revoke(&mut files), Err(Failures { first, rest })
        if first == write && rest.iter().all(Option::is_none))
    );
    assert_eq!(files.changes().len(), 2);
}

#[test]
fn keep_new_id() {
    let Pending {
        mut files,
        mut reads,
        mut poll,
        mut queue,
        mut peer,
    } = Pending::try_new().expect("pending receive");
    peer.write_all(b"x").expect("ready byte");
    let budget = quota::Ledger::<()>::new(1);
    let mut storage = Poll::storage();
    let event = poll
        .wait(
            &mut files,
            &mut storage,
            1,
            Some(Duration::from_secs(5)),
            &mut budget.lease_up::<()>(1),
        )
        .expect("readable")
        .next()
        .expect("read event");
    let key = NonZeroUsize::new(event.data()).expect("read key");
    let old = reads.occupied(Query::Echo(key)).expect("read");
    let file = old.get().file();
    let stale = old.get().id();
    let next = key.saturating_add(1);
    old.cancel(&mut files).expect("retire original");
    assert!(reads.occupied(Query::Echo(key)).is_none());
    Arm::new(&mut files, &mut reads, &mut poll).recv(
        next,
        Physical::at::<1>(),
        queue.vacant().expect("replacement vacancy"),
    );
    let id = Id::new(Physical::at::<0>(), -1);
    files
        .edit()
        .interest::<{ libc::EVFILT_READ }>(id)
        .expect("read cell")
        .arm(libc::EV_ENABLE, NonZeroUsize::MIN);
    let failure = Failure::Revoke {
        fd: usize::MAX,
        filter: change::Filter::Read,
        errno: Errno::NOT_FOUND,
    };
    assert_eq!(
        poll.revoke(&mut files).map_err(|failures| failures.first),
        Err(failure)
    );
    assert_eq!(poll.check(), Err(failure));
    assert!(reads.occupied(Query::Exact(stale)).is_none());
    let slot = reads.occupied(Query::Echo(next)).expect("replacement");
    assert!(slot.socket(&files, &mut poll).is_none());
    assert!(reads.occupied(Query::Echo(key)).is_none());
    assert_eq!(received(&mut reads, next), Some(file));
    assert_eq!(files.changes().len(), 2);
    assert!(queue.entries().is_empty());
}

#[test]
fn keeps_edits() {
    let mut files = Files::try_new(Layout).expect("file table");
    let mut poll = Poll::try_new().expect("reactor owner");
    let id = Id::new(Physical::at::<1>(), -1);
    files
        .edit()
        .interest::<{ libc::EVFILT_READ }>(id)
        .expect("absent read cell")
        .delete();
    files
        .edit()
        .interest::<{ libc::EVFILT_WRITE }>(id)
        .expect("invalid write cell")
        .arm(libc::EV_ADD, NonZeroUsize::MIN);
    let source = quota::Ledger::<()>::new(2);
    let mut budget = source.lease_up::<()>(usize::MAX);
    let mut storage = Poll::storage();
    let failure = Failure::Ready(ready::Cause::Wait(Errno::BAD_DESCRIPTOR));
    assert_eq!(
        poll.wait(
            &mut files,
            &mut storage,
            0,
            Some(Duration::ZERO),
            &mut budget,
        )
        .err()
        .expect("invalid update retains exact native error"),
        failure
    );
    assert_eq!(poll.check(), Err(failure));
    assert_eq!(files.changes().len(), 2);
    assert_eq!(*budget.item(), 0);
}
