pub mod common;

use crate::common::slots::Slots;
use dope_core::driver::life::native;
use dope_kqueue::{Backend, reactor::watch, ring::Slot};

use std::{iter, os::fd::AsRawFd as _};

use dope_kqueue::output::{self, pending};
use dope_kqueue::{
    reactor::{
        ready::Poll as _,
        retry::{self, Attempt, Entry as _, Occupied as _, State as _},
    },
    table::{
        Files as _,
        change::{Changes as _, Id as _},
    },
};
use dope_sys::{
    Errno,
    engine::{Install as _, Local, Port as _, Queue as _, admit},
    io::reactor::{
        complete::{self, Queue as _, Vacancy as _},
        ready::Fault,
        submit::{Control as _, Target as _},
    },
    ring::cqe::{flags::Flags, outcome},
    table::{
        change,
        token::{Codec as _, Encoded},
    },
};

use crate::common::{
    Failure, Native,
    cancel::{
        Context,
        write::{Blocked, Key, Outcome, Write},
    },
    slots::inputs::Physical,
    socket::{try_blocked, try_pair},
};

type Poll = watch::Poll<Slots, Failure>;
type Token = Encoded<native::Context>;

type Pending<'a> = pending::Pending<&'a Context>;
type File<'a> = <Pending<'a> as retry::Entry>::File;
type Retry<'s, 'a> = output::Retry<'s, &'a Context, Write, Poll>;

#[test]
fn socket_error() {
    use std::{fs, os::fd::AsFd as _};

    let file = fs::File::open("/dev/null").expect("non-socket descriptor");
    assert!(matches!(
        Attempt::connected::<&Context>(file.as_fd()),
        Attempt::Ready(Err(error)) if error.code().get() == libc::ENOTSOCK
    ));
}

#[test]
fn cancel_keeps_indices() {
    let Blocked {
        mut files,
        mut state,
        mut poll,
        mut queue,
        mut peer,
        raw,
        buffered,
    } = Blocked::try_new().expect("blocked write fixture");
    let target = state
        .first()
        .expect("blocked write must retain target and fd");
    {
        let owner = state.occupied_fd(raw).expect("original descriptor indexes");
        assert_eq!(Pending::file(owner.record()).fd(), raw);
    }
    assert!(state.occupied(Key::Other).is_none());
    assert!(state.occupied_fd(peer.as_raw_fd()).is_none());
    assert!(state.first() == Some(target));
    {
        let entries = state.files().map(|id| (id, change::Filter::Write));
        let outside = File::new(Physical::at::<3>(), peer.as_raw_fd());
        let result = files.try_delete(entries.chain(iter::once((outside, change::Filter::Read))));
        assert!(matches!(
            &result,
            Err(error)
            if error.into_parts() == (Physical::at::<3>().index(), change::Filter::Read)
        ));
    }
    assert!(state.first() == Some(target));
    assert_eq!(files.changes().len(), 1);
    assert!(poll.check().is_ok());
    queue.vacant().expect("fill completion queue").push(Write {
        key: Key::Other,
        result: Outcome::Sent(Err(Errno::BAD_DESCRIPTOR)),
    });
    assert!(matches!(
        Retry::new(&mut files, &mut state, &mut poll)
            .try_cancel::<Failure>(Key::Active, &mut queue),
        Err(admit::Error::Full(_))
    ));
    assert!(state.first() == Some(target));
    queue.pop_front().expect("original completion");
    assert!(queue.is_empty());
    Retry::new(&mut files, &mut state, &mut poll)
        .try_cancel::<Failure>(Key::Active, &mut queue)
        .expect("original pending write");
    assert!(state.first().is_none());
    assert!(
        state
            .occupied(target)
            .map(retry::Occupied::remove)
            .is_none()
    );
    {
        let event = queue.pop_front().expect("canceled write");
        let event = match event {
            complete::Dequeued::Emit(event) => Ok(event),
            complete::Dequeued::Reclaim(event) => Err(event),
        }
        .expect("write completion must be emitted");
        assert_eq!(event.key, Key::Active);
        let result = match event.result {
            Outcome::Sent(result) => Ok(result),
            Outcome::Connected(result) => Err(result),
        }
        .expect("cancelled write must report a send completion");
        assert_eq!(result, Err(Errno::CANCELED));
    }
    assert!(queue.is_empty());
    let mut received = 0;
    loop {
        let mut bytes = [0; 4096];
        match peer.read(&mut bytes) {
            Ok(count) => {
                assert_ne!(count, 0);
                assert!(bytes[..count].iter().all(|&byte| byte == 42));
                received += count;
            }
            Err(error) => {
                assert!(error.is_block(), "drain peer: {error:?}");
                break;
            }
        }
    }
    assert_eq!(received, buffered.get());
}

#[test]
fn write_error_completes() {
    let mut blocked = Blocked::try_new().expect("blocked write fixture");
    Retry::new(&mut blocked.files, &mut blocked.state, &mut blocked.poll).dispatch(
        Key::Active,
        Some(Errno::BAD_DESCRIPTOR),
        blocked.queue.vacant().expect("terminal vacancy"),
    );
    assert!(blocked.state.first().is_none());
    assert!(matches!(
        blocked.queue.pop_front(),
        Some(complete::Dequeued::Emit(Write {
            key: Key::Active,
            result: Outcome::Sent(Err(Errno::BAD_DESCRIPTOR)),
        }))
    ));
    assert_eq!(blocked.poll.check(), Ok(()));
}

#[test]
fn cancel_last_cell() {
    use dope_core::driver::route::SLOT_BITS;
    use dope_sys::{engine::admit::Service as _, io::Close as _, table::token::host::Context as _};

    let mut owner = Native::try_new::<1>().expect("kqueue");
    let ring = &mut owner.ring;
    let (socket, _peer, _) = try_blocked().expect("blocked send");
    ring.install(Slot::ZERO, socket).expect("send slot");
    let key = native::Context::read_key(1 << SLOT_BITS).expect("first generation");
    let target = Token::flight(key);
    let cancel = Token::cancel_key(key);
    owner.send_blocked(target).expect("send vacancy");
    let ring = &mut owner.ring;
    ring.commit().expect("arm write");
    for (token, errno) in [(target, Errno::CANCELED), (cancel, Errno::NOT_FOUND)] {
        ring.submission()
            .try_one()
            .expect("sole vacancy")
            .cancel::<false>(target, cancel)
            .expect("cancel by token");
        ring.commit().expect("withdraw write");
        let receipt = ring.pop().expect("cancellation receipt");
        assert!(receipt.local.is_none());
        assert_eq!(
            receipt.raw.into_parts(),
            complete::Parts {
                token,
                outcome: outcome::Outcome::from_error(errno),
                flags: Flags::new(0),
            }
        );
        assert!(ring.pop().is_none());
    }
    owner.ring.try_close().expect("kqueue close");
}

#[test]
fn armed_close_order() {
    let mut owner = Native::try_new::<4>().expect("kqueue");
    let ring = &mut owner.ring;
    let (socket, mut peer, _) = try_blocked().expect("blocked socket");
    ring.install(Slot::ZERO, socket).expect("install socket");
    let [read, write, close, prefix] = [1, 2, 3, 4].map(<Token as complete::Token>::decode);
    admit::Guard::<native::Context>::recv(
        ring.submission().try_one().expect("read vacancy"),
        Native::physical::<0>().expect("read slot"),
        read,
    );
    owner.send_blocked(write).expect("send vacancy");
    let ring = &mut owner.ring;
    ring.commit().expect("arm both directions");
    let pair = [
        Backend::shutdown(Slot::ZERO, Token::prepare()),
        Backend::close(Slot::ZERO, close),
    ];
    ring.submission()
        .try_push(&[Backend::nop(prefix)])
        .expect("prefix");
    assert!(matches!(
        ring.submission().try_push(&pair),
        Err(admit::Error::Full(_))
    ));
    peer.write_all(b"x")
        .expect("rejected shutdown left socket open");
    assert_eq!(ring.pop().expect("prefix").raw.into_parts().token, prefix);
    ring.submission().try_push(&pair).expect("exact capacity");
    let canceled = outcome::Outcome::from_error(Errno::CANCELED);
    for (token, outcome) in [
        (read, canceled),
        (write, canceled),
        (close, outcome::Outcome::new(0)),
    ] {
        let receipt = ring.pop().expect("ordered terminal");
        assert!(receipt.local.is_none());
        assert_eq!(
            receipt.raw.into_parts(),
            complete::Parts {
                token,
                outcome,
                flags: Flags::new(0),
            }
        );
    }
    assert!(ring.pop().is_none());
    ring.commit().expect("closed without reactor failure");
}

#[test]
fn close_prep_faults() {
    let mut owner = Native::try_new::<3>().expect("kqueue");
    let ring = &mut owner.ring;
    let (socket, _peer) = try_pair().expect("socket pair");
    ring.install(Slot::ZERO, socket).expect("receive slot");
    admit::Guard::<native::Context>::recv(
        ring.try_one().expect("receive vacancy"),
        Native::physical::<0>().expect("physical slot"),
        <Token as complete::Token>::decode(2),
    );
    ring.commit().expect("arm receive");
    let (socket, mut peer) = try_pair().expect("retiring pair");
    let retiring = Slot::from_le([1, 0, 0]);
    ring.install(retiring, socket).expect("retiring slot");
    let closed = <Token as complete::Token>::decode(3);
    let outside = Slot::from_le([u8::MAX; 3]);
    let prepare = Token::prepare();
    let group = [
        Backend::shutdown(outside, prepare),
        Backend::close(outside, <Token as complete::Token>::decode(1)),
        Backend::close(retiring, closed),
    ];
    ring.submission()
        .try_push(&group)
        .expect("linked pair and independent close");
    let error = Fault::Missing(Errno::INVALID_ARGUMENT);
    assert_eq!(ring.commit(), Err(error));
    let (first, rest) = ring.cancel_all().err().expect("revoke refused");
    assert_eq!(first, error);
    assert!(rest.iter().all(Option::is_none));
    assert!(ring.output().is_none());
    let receipt = ring.pop().expect("failed shutdown");
    assert!(receipt.local.is_none());
    assert_eq!(
        receipt.raw.into_parts(),
        complete::Parts {
            token: prepare,
            outcome: outcome::Outcome::from_error(Errno::BAD_DESCRIPTOR),
            flags: Flags::new(0),
        }
    );
    let receipt = ring.pop().expect("admitted close after fault");
    assert!(receipt.local.is_none());
    assert_eq!(
        receipt.raw.into_parts(),
        complete::Parts::new(closed, outcome::Outcome::new(0), Flags::new(0))
    );
    assert_eq!(peer.read(&mut [0]).expect("retired peer"), 0);
    assert!(ring.pop().is_none());
    assert_eq!(
        ring.submission().try_push(&group),
        Err(admit::Error::Rejected(error))
    );
}

#[test]
fn cancel_all_above_depth() {
    let mut owner = Native::try_new::<1>().expect("kqueue");
    let ring = &mut owner.ring;
    let (socket, _peer, _) = try_blocked().expect("blocked socket");
    ring.install(Slot::ZERO, socket).expect("duplex slot");
    let [read, write, prefix] = [1, 2, 3].map(<Token as complete::Token>::decode);
    admit::Guard::<native::Context>::recv(
        ring.try_one().expect("receive vacancy"),
        Native::physical::<0>().expect("physical slot"),
        read,
    );
    owner.send_blocked(write).expect("send vacancy");
    let ring = &mut owner.ring;
    ring.commit().expect("arm both directions");
    ring.try_push(&[Backend::nop(prefix)]).expect("fill queue");
    ring.cancel_all().expect("revoke both filters");
    ring.acquire().expect("stopping");
    let queued = ring.pop().expect("prior completion");
    assert!(queued.local.is_none());
    assert_eq!(
        queued.raw.into_parts(),
        complete::Parts::new(prefix, outcome::Outcome::new(0), Flags::new(0))
    );
    for target in [read, write] {
        let receipt = ring.pop().expect("distinct target terminal");
        assert!(matches!(
            receipt.local,
            Some(complete::Dequeued::Emit(Local::Terminal))
        ));
        assert_eq!(
            receipt.raw.into_parts(),
            complete::Parts::new(
                target,
                outcome::Outcome::from_error(Errno::CANCELED),
                Flags::new(0)
            )
        );
    }
    assert!(ring.pop().is_none());
    assert_eq!(ring.refresh().expect("quiescent").get(), 0);
}
