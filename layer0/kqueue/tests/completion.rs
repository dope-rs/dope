pub mod common;

use std::{cell::Cell, num::NonZero, task::Poll, time::Duration};

use dope_core::driver::life::native::Context;
use dope_kqueue::{Backend, ring::Slot, store::done};
use dope_sys::{
    Errno,
    engine::{Install as _, Local, Port as _, Queue as _, Retirement, admit::Guard},
    io::reactor::{
        complete::{Dequeued, Parts, Queue as _, Token as _, Vacancy as _, flags::Flow},
        submit::{Control as _, Target as _},
    },
    ring::cqe::{flags::Flags, outcome::Outcome},
    table::token::Encoded,
};

use crate::common::{Native, Record, socket::try_pair};

type Queue<'a> = done::Queue<Record<'a>, NonZero<u32>>;

#[test]
fn suppression_keeps_owners() {
    let retired = Cell::new(0);
    let key = NonZero::<u8>::MIN;
    let mut queue =
        Queue::try_new(NonZero::<u32>::MIN.saturating_add(2)).expect("completion storage");
    for value in 0..3 {
        queue.vacant().expect("reserved capacity").push(Record {
            key: (value != 2).then_some(key),
            value,
            terminal: false,
            retired: &retired,
        });
    }
    assert!(matches!(
        queue.pop_front(),
        Some(Dequeued::Emit(Record { value: 0, .. }))
    ));
    queue.vacant().expect("wrapped vacancy").push(Record {
        key: Some(key),
        value: 3,
        terminal: true,
        retired: &retired,
    });
    assert!(queue.is_terminal(key));
    queue.suppress(key);
    assert_eq!(retired.get(), 1);
    assert!(queue.is_terminal(key));
    for value in 1..4 {
        let entry = queue.pop_front().expect("retained completion");
        let event = match entry {
            Dequeued::Emit(event) => {
                assert_eq!(value, 2);
                event
            }
            Dequeued::Reclaim(event) => {
                assert_ne!(value, 2);
                event
            }
        };
        assert_eq!(event.value, value);
        assert_eq!(event.key, (value != 2).then_some(key));
        assert_eq!(retired.get(), value);
    }
    assert_eq!(retired.get(), 4);
    assert!(!queue.is_terminal(key));

    queue.vacant().expect("reused capacity").push(Record {
        key: Some(key),
        value: 4,
        terminal: true,
        retired: &retired,
    });
    assert!(matches!(
        queue.pop_front(),
        Some(Dequeued::Emit(Record { value: 4, .. }))
    ));
    assert_eq!(retired.get(), 5);
}

#[test]
fn more_keeps_pending() {
    let retired = Cell::new(0);
    let key = NonZero::<u8>::MIN;
    let mut queue = Queue::try_new(NonZero::<u32>::MIN).expect("completion storage");
    queue.vacant().expect("reserved capacity").push(Record {
        key: Some(key),
        value: 7,
        terminal: false,
        retired: &retired,
    });
    assert!(!queue.is_terminal(key));
    queue.suppress(key);
    assert!(!queue.is_terminal(key));
    assert!(matches!(
        queue.pop_front(),
        Some(Dequeued::Reclaim(Record {
            value: 7,
            terminal: false,
            ..
        }))
    ));
    assert_eq!(retired.get(), 1);
}

#[test]
fn suppressed_native_owners() {
    use std::{
        io::Read as _,
        net::{Ipv4Addr, TcpListener, TcpStream},
    };

    use dope_sys::io::{Close as _, socket::Prepare as _};

    let mut owner = Native::try_new::<7>().expect("kqueue");
    let ring = &mut owner.ring;
    let [accept, recv, prep, close_rx, unlisten, retire] =
        [1, 2, 3, 4, 5, 6].map(Encoded::<Context>::decode);
    let rx = Native::physical::<1>().expect("receive slot");
    let listen = Native::physical::<2>().expect("listener slot");
    let reader = Slot::from_le(rx.into());
    let listener = Slot::from_le(listen.into());
    let (socket, mut sender) = try_pair().expect("stream pair");
    ring.install(reader, socket).expect("receive socket");
    let server = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("local listener");
    let address = server.local_addr().expect("listener address");
    let handle = Backend::adopt(server.into()).expect("nonblocking listener");
    ring.install(listener, handle).expect("listening socket");
    Guard::<Context>::accept_multi(ring.try_one().expect("accept"), listen, accept);
    Guard::<Context>::recv(ring.try_one().expect("receive"), rx, recv);

    let timeout = Duration::from_secs(5);
    let mut peer = TcpStream::connect_timeout(&address, timeout).expect("peer");
    ring.try_wait(Some(timeout)).expect("accept readiness");
    assert!(!ring.can_accept());
    sender.write_all(b"x").expect("one byte");
    ring.try_wait(Some(timeout)).expect("receive readiness");
    ring.try_push(&[
        Backend::shutdown(Slot::from_le([3, 0, 0]), prep),
        Backend::close(reader, close_rx),
        Backend::close(listener, unlisten),
    ])
    .expect("two retained owners and five cleanup receipts");

    let accepted = ring.pop().expect("suppressed accept");
    assert!(matches!(
        accepted.local,
        Some(Dequeued::Reclaim(Local::Packet))
    ));
    assert_eq!(
        accepted.raw.into_parts(),
        Parts::new(accept, Outcome::new(0), Flags::receive(Flow::More, None))
    );
    assert!(!ring.can_accept());
    assert!(matches!(
        ring.try_retire(Slot::ZERO, Backend::close(Slot::ZERO, retire)),
        Ok(Poll::Ready(Retirement::Closed(None)))
    ));
    assert!(ring.can_accept());
    peer.set_read_timeout(Some(timeout)).expect("bounded read");
    assert_eq!(peer.read(&mut [0]).expect("retired connection"), 0);

    assert!(matches!(
        owner.receive(recv).expect("suppressed receive"),
        Some(Dequeued::Reclaim(Local::Packet))
    ));

    let ring = &mut owner.ring;
    let canceled = Outcome::from_error(Errno::CANCELED);
    for (token, outcome) in [
        (prep, Outcome::from_error(Errno::BAD_DESCRIPTOR)),
        (recv, canceled),
        (close_rx, Outcome::new(0)),
        (accept, canceled),
        (unlisten, Outcome::new(0)),
    ] {
        let entry = ring.pop().expect("cleanup receipt");
        assert!(entry.local.is_none());
        assert_eq!(
            entry.raw.into_parts(),
            Parts::new(token, outcome, Flags::new(0))
        );
    }
    assert!(ring.pop().is_none());
    owner.ring.try_close().expect("quiescent ring");
}

#[test]
fn suppressed_accept_error() {
    use dope_sys::io::socket::{Source as _, accept};
    use std::os::fd::AsFd as _;

    let mut owner = Native::try_new::<2>().expect("kqueue");
    let ring = &mut owner.ring;
    let (socket, mut peer) = try_pair().expect("connected pair");
    peer.write_all(b"x").expect("readable non-listener");
    let errno = Backend::accept::<Errno>(socket.as_fd(), None)
        .err()
        .expect("not a listener");
    assert!(!errno.is_block());
    ring.install(Slot::ZERO, socket).expect("receive slot");
    let [target, close] = [1, 2].map(Encoded::<Context>::decode);
    Guard::<Context>::accept_multi(
        ring.try_one().expect("accept vacancy"),
        Native::physical::<0>().expect("physical slot"),
        target,
    );
    ring.try_wait(Some(Duration::from_secs(5))).expect("ready");
    assert!(matches!(
        ring.try_retire(Slot::ZERO, Backend::close(Slot::ZERO, close)),
        Ok(Poll::Ready(Retirement::Closed(None)))
    ));
    let failed = ring.pop().expect("suppressed native error");
    assert!(matches!(
        failed.local,
        Some(Dequeued::Reclaim(Local::Accept(accept::Error::Syscall(actual)))) if actual == errno
    ));
    assert_eq!(
        failed.raw.into_parts(),
        Parts::new(
            target,
            Outcome::from_error(errno),
            Flags::receive(Flow::More, None)
        )
    );
    let terminal = ring.pop().expect("retirement terminal");
    assert!(matches!(
        terminal.local,
        Some(Dequeued::Reclaim(Local::Terminal))
    ));
    assert_eq!(
        terminal.raw.into_parts(),
        Parts::new(target, Outcome::from_error(Errno::CANCELED), Flags::new(0))
    );
    assert!(ring.pop().is_none());
    assert!(ring.can_accept());
}
