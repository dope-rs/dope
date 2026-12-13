use crate::common::slots::inputs::Layout;
pub mod common;

use crate::common::slots::Slots;
use dope_kqueue::reactor::watch;
use dope_kqueue::store::table;

use std::{array, iter, num::NonZeroUsize, os::fd::AsRawFd as _, time::Duration};

use dope_kqueue::reactor::input::{self, sealed};
use dope_kqueue::{
    reactor::{
        read::{self, Entry as _},
        ready::{Failures, Poll as _},
    },
    table::{
        Files as _,
        change::{Batch as _, Changes as _, Delete as _, Id as _, Interest as _},
        registry::{Entry as _, Occupied as _, Query},
    },
};
use dope_sys::{
    Errno,
    io::{
        reactor::{complete::Queue as _, ready},
        socket::accept,
    },
    table::{change, registry},
};
use o3::{depot::map::Plan, mem::quota};

use crate::common::{
    Failure, Native,
    cancel::{
        Context, Event,
        pending::{Pending, insert},
    },
    slots::inputs::Physical,
    socket::try_pair,
};

type Files = table::Files<Slots>;
type Poll = watch::Poll<Slots, Failure>;

type Entry = sealed::Slot<Context>;
use dope_kqueue::reactor::input::sealed::registry::Reads;

type Id = <Entry as read::Call>::File;
type Arm<'a> = input::Arm<'a, Context, Event, Poll>;

#[test]
fn accept_keeps_cause() {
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
                    Entry::recv(id, NonZeroUsize::MIN.saturating_add(1)),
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
        assert!(pending.queue.is_empty());
        assert_eq!(pending.reads.files().collect::<Vec<_>>(), before);
    }
}

#[test]
fn prepare_rolls() {
    let mut pending = Pending::try_new().expect("pending fixture");
    let mut reads = Reads::<Context>::try_new(Plan::fixed::<4>()).expect("registry storage");
    let file = pending
        .files
        .raw(Physical::at::<1>())
        .expect("owned descriptor");
    let key = NonZeroUsize::MIN;
    let id = Id::new(Physical::at::<1>(), file);
    assert!(matches!(insert(&mut reads, Entry::recv(id, key)), Ok(actual) if actual == key));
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
    assert_eq!(reads.find(key, read::Family::Recv), Some(id));
    let tail = pending.files.edit().tail(8);
    assert_eq!(tail.as_slice().len(), 1);
    assert_eq!(tail.as_slice()[0].flags, libc::EV_ADD | libc::EV_DISPATCH);
    assert_eq!({ tail.as_slice()[0].ident }, file as libc::uintptr_t);
    drop(tail);
    assert!(pending.is_pending());
}

#[test]
fn plan_commits() {
    let mut pending = Pending::try_new().expect("pending fixture");
    let file = pending
        .files
        .raw(Physical::at::<1>())
        .expect("owned descriptor");
    let plan = {
        let entries = [Entry::recv(
            Id::new(Physical::at::<1>(), file),
            NonZeroUsize::MIN,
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
fn remove_holds() {
    let mut pending = Pending::try_new().expect("pending fixture");
    let mut reads = Reads::<Context>::try_new(Plan::fixed::<4>()).expect("registry storage");
    let raw = pending.peer.as_raw_fd();
    let id = Id::new(Physical::at::<3>(), raw);
    let key = NonZeroUsize::MIN;
    assert!(matches!(insert(&mut reads, Entry::recv(id, key)), Ok(actual) if actual == key));
    let result = reads.remove_fd(raw, &mut pending.files);
    assert_eq!(
        result,
        Err(change::Index::new(
            Physical::at::<3>().index(),
            change::Filter::Read
        ))
    );
    assert_eq!(reads.find(key, read::Family::Recv), Some(id));
    assert!(pending.is_pending());
    assert!(matches!(
        reads.try_vacant(Entry::recv(id, key.saturating_add(1))),
        Err((_, registry::Failure::FileOccupied))
    ));
}

#[test]
fn keeps_registry_identity() {
    let mut reads = Reads::<Context>::try_new(Plan::fixed::<4>()).expect("registry");
    let physical = [
        Physical::at::<0>(),
        Physical::at::<1>(),
        Physical::at::<2>(),
        Physical::at::<3>(),
    ];
    let ids = physical.map(|slot| Id::new(slot, 41 + u32::from(slot) as i32));
    let keys = [1, 65, 129, 193].map(|key| NonZeroUsize::new(key).expect("key"));
    let calls = array::from_fn::<_, 4, _>(|index| Entry::recv(ids[index], keys[index]).id());
    reads
        .try_vacant(Entry::recv(ids[0], keys[0]))
        .ok()
        .expect("borrowed vacancy");
    for index in 0..4 {
        assert!(matches!(
            insert(&mut reads, Entry::recv(ids[index], keys[index])),
            Ok(actual) if actual == keys[index]
        ));
    }
    assert!(matches!(
        reads.try_vacant(Entry::recv(ids[0], keys[0])),
        Err((_, registry::Failure::TargetOccupied))
    ));
    let next = NonZeroUsize::new(257).expect("next key");
    assert!(matches!(
        reads.try_vacant(Entry::recv(ids[0], next)),
        Err((_, registry::Failure::TargetFull))
    ));
    let stale = Entry::message(ids[0], keys[0], ()).id();
    assert!(reads.get(Query::Exact(stale)).is_none());
    assert!(reads.take(stale).is_none());
    assert!(reads.take(calls[0]).is_some());
    assert!(matches!(
        reads.try_vacant(Entry::recv(ids[1], next)),
        Err((_, registry::Failure::FileOccupied))
    ));
    assert!(matches!(
        insert(&mut reads, Entry::message(ids[0], keys[0], ())),
        Ok(actual) if actual == keys[0]
    ));
    assert!(reads.get(Query::Exact(calls[0])).is_none());
    assert_eq!(reads.get(Query::Echo(keys[0])).map(Entry::id), Some(stale));
    assert_eq!(reads.take(stale).map(|entry| entry.id()), Some(stale));
    for call in &calls[1..] {
        assert_eq!(reads.take(*call).map(|entry| entry.id()), Some(*call));
    }
    assert_eq!(reads.files().count(), 0);
    assert!(reads.get(Query::Echo(keys[0])).map(Entry::id).is_none());
    for index in 0..4 {
        assert!(insert(&mut reads, Entry::recv(ids[index], keys[index])).is_ok());
        let occupied = reads
            .occupied(keys[index], read::Family::Recv)
            .expect("occupied read");
        assert_eq!(occupied.remove().id(), calls[index]);
        assert!(insert(&mut reads, Entry::recv(ids[index], keys[index])).is_ok());
    }
}

#[test]
fn remove_fd_reuses() {
    let mut pending = Pending::try_new().expect("pending fixture");
    let key = NonZeroUsize::MIN;
    let id = pending.reads.find(key, read::Family::Recv).expect("read");
    assert_eq!(
        pending.reads.remove_fd(id.fd(), &mut pending.files),
        Ok(Some(key))
    );
    assert_eq!(
        pending.reads.remove_fd(id.fd(), &mut pending.files),
        Ok(None)
    );
    assert!(insert(&mut pending.reads, Entry::recv(id, key)).is_ok());
}

#[test]
fn cancel_queued_receive() {
    use dope_core::driver::{life::native, route::SLOT_BITS};
    use dope_kqueue::ring::Slot;
    use dope_sys::{
        engine::{
            Install as _, Port as _, Queue as _,
            admit::{Guard, Service as _},
        },
        io::{
            Close as _,
            reactor::{complete::Parts, submit::Target as _},
        },
        ring::cqe::{flags::Flags, outcome::Outcome},
        table::token::{Codec as _, Encoded, host::Context as _},
    };

    let mut owner = Native::try_new::<1>().expect("kqueue");
    let ring = &mut owner.ring;
    let (socket, mut peer) = try_pair().expect("socket pair");
    ring.install(Slot::ZERO, socket).expect("receive slot");
    let key = native::Context::read_key(1 << SLOT_BITS).expect("flight");
    let target = Encoded::<native::Context>::flight(key);
    let cancel = Encoded::<native::Context>::cancel_key(key);
    Guard::<native::Context>::recv(
        ring.try_one().expect("receive vacancy"),
        Native::physical::<0>().expect("receive slot"),
        target,
    );
    ring.commit().expect("arm receive");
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
fn receipts_full() {
    let mut files = Files::try_new(Layout).expect("file table");
    let mut poll = Poll::try_new().expect("reactor owner");
    let id = Id::new(Physical::at::<1>(), -1);
    files
        .edit()
        .read(id)
        .expect("read cell")
        .arm(libc::EV_ADD, NonZeroUsize::MIN);
    files
        .edit()
        .write(id)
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
fn revoke_keeps_replacement() {
    use dope_kqueue::reactor::ready::delivery::Event as _;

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
    let old = reads.get(Query::Echo(key)).expect("read");
    let file = old.file();
    let stale = old.id();
    let next = key.saturating_add(1);
    Arm::new(&mut files, &mut reads, &mut poll)
        .try_cancel::<Failure>(key, read::Family::Recv, &mut queue)
        .expect("retire original");
    let terminal = Event::try_emit(queue.pop_front().expect("terminal")).expect("canceled");
    assert_eq!(terminal.key, key);
    Arm::new(&mut files, &mut reads, &mut poll).recv(
        next,
        Physical::at::<1>(),
        queue.vacant().expect("replacement vacancy"),
    );
    let id = Id::new(Physical::at::<0>(), -1);
    files
        .edit()
        .read(id)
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
    let mut arm = Arm::new(&mut files, &mut reads, &mut poll);
    arm.finish(stale);
    assert_eq!(arm.enable(file, next), read::Enabled::Failed);
    assert!(reads.get(Query::Echo(key)).is_none());
    assert_eq!(reads.find(next, read::Family::Recv), Some(file));
    assert_eq!(files.changes().len(), 2);
    assert!(queue.is_empty());
}

#[test]
fn mixed_error_keeps_edits() {
    let mut files = Files::try_new(Layout).expect("file table");
    let mut poll = Poll::try_new().expect("reactor owner");
    let id = Id::new(Physical::at::<1>(), -1);
    files.edit().read(id).expect("absent read cell").delete();
    files
        .edit()
        .write(id)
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
