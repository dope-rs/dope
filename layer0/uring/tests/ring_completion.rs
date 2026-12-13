pub mod common;

use std::{array, mem, time::Duration};

use dope::runtime::process;
use dope_sys::thread::Join;
use dope_sys::{
    Errno,
    engine::{
        Queue as _,
        admit::{self, Service as _},
        register,
    },
    io::{
        Close as _,
        reactor::{
            Full,
            complete::{Decode, Parts, flags},
            submit::{self, Control as _, Poll as _},
        },
    },
    probe,
    ring::{
        cqe::{flags::Flags, outcome::Outcome},
        enter,
    },
};
use dope_uring::Backend;
use dope_uring::reactor::ring::{self, enter::Timeout};
use o3::{base::num::bounded, mem::slot};

use crate::common::{
    cleanup::try_create,
    ring::{BATCH_WIDTH, BATCHES, CAPACITY, WAIT, seccomp::Filter},
};

type Checked = ring::Outcome<u64, u8>;
type Poll<'a, T> = <Backend as submit::Control>::Poll<'a, T>;

fn completion(ring: &mut ring::Ring<u64>, timeout: &Timeout) -> Parts<u64, Outcome, Flags> {
    ring.enter()
        .try_wait(Some(timeout))
        .expect("completion wait");
    let mut queue = ring.completion();
    queue.acquire();
    let entry = queue.pop().expect("missing completion");
    queue.publish();
    entry.into_parts()
}

#[test]
fn cancel_all_accepts_count() {
    use std::os::{fd::AsFd as _, unix::net::UnixStream};

    const TOKEN: u64 = 0xfeed_cafe;

    let mut ring = try_create::<u64, 2, 4>(false).expect("ring fixture");
    let (reader, _writer) = UnixStream::pair().expect("unix stream pair");
    let poll = Poll::new(
        register::Source::new(reader.as_fd(), register::Interest::Readable),
        TOKEN,
    );
    ring.sq().try_one().expect("poll capacity").poll(&poll);
    ring.enter().try_submit().expect("poll submission");
    ring.registry()
        .cancel_all()
        .expect("synchronous cancellation");
    let timeout = Timeout::try_from(WAIT).expect("cancel timeout");
    let parts = completion(&mut ring, &timeout);
    let expected = Parts {
        token: TOKEN,
        outcome: Outcome::from_error(Errno::CANCELED),
        flags: parts.flags,
    };
    let done = Checked::new(parts, 7).expect("valid cancellation flags");
    assert!(done.meta().flow() == flags::Flow::Last);
    assert!(matches!(
        done.zero().map_err(probe::Failure::into_parts),
        Err((7, probe::Check::Rejected(observed))) if observed == expected
    ));
    assert!(ring.try_close().is_ok(), "ring teardown failed");
}

#[test]
fn multishot_keeps_tail() {
    use std::{
        io::{Read as _, Write as _},
        os::{fd::AsFd as _, unix::net::UnixStream},
    };

    const TOKEN: u64 = 0x51a7_0001;
    const SHOTS: u8 = 64;

    let mut ring = try_create::<u64, 4, 8>(true).expect("ring fixture");
    let (mut reader, mut writer) = UnixStream::pair().expect("unix stream pair");
    let poll = Poll::multi(reader.as_fd(), TOKEN);
    ring.sq().try_one().expect("poll capacity").poll(&poll);
    let timeout = Timeout::try_from(WAIT).expect("poll timeout");

    for shot in 0..SHOTS {
        writer.write_all(&[shot]).expect("write poll stimulus");
        let parts = completion(&mut ring, &timeout);
        let meta = parts.flags.decode().expect("completion flags");
        assert_eq!(parts.token, TOKEN);
        let Decode::Value(value) = parts.outcome.decode() else {
            panic!("poll completion failed");
        };
        assert!(value.get() & u32::from(libc::POLLIN.unsigned_abs()) != 0);
        assert!(meta.flow() == flags::Flow::More);
        let mut observed = [0];
        reader
            .read_exact(&mut observed)
            .expect("consume poll stimulus");
        assert_eq!(observed, [shot]);
    }

    ring.sq()
        .try_one()
        .expect("cancel capacity")
        .cancel::<false>(TOKEN, TOKEN)
        .expect("cancel submission");
    let parts = completion(&mut ring, &timeout);
    assert_eq!(parts.token, TOKEN);
    let done = Checked::new(parts, 0).expect("valid terminal flags");
    assert!(done.canceled().is_ok());
    assert!(ring.try_close().is_ok(), "ring teardown failed");
}

#[test]
fn batches_wrap() {
    let mut ring = try_create::<u64, CAPACITY, { CAPACITY * 2 }>(true).expect("ring fixture");
    let files = bounded::raw::U32::<1, { u32::MAX }>::exact::<16>();
    let range = bounded::raw::U32::<1, { u32::MAX }>::exact::<8>();
    ring.prepare(files, Some(range)).expect("ring admission");

    assert!(ring.inspect().is_ok());

    let mut registry = ring.registry();
    let canceled = registry.cancel(u64::MAX);
    assert!(
        matches!(canceled, Ok(count) if count.get() == 0)
            || matches!(canceled, Err(errno) if errno.is_code(Errno::NOT_FOUND))
    );
    let mut place = mem::MaybeUninit::uninit();
    let mut ring = ring
        .try_register(slot::Vacant::new(&mut place))
        .expect("ring registration failed");
    assert_eq!(ring.refresh().get(), 0);

    let timeout = Timeout::try_from(WAIT).expect("batch timeout");
    for batch in 0..BATCHES {
        let base = batch * u64::from(BATCH_WIDTH);
        let mut queue = ring.sq();
        queue.refresh();
        assert!(queue.is_empty());
        let queue = ring.sq();
        let entries: [_; BATCH_WIDTH as usize] =
            array::from_fn(|index| Backend::nop(base + index as u64));
        let prepared = queue.prepare(&entries).expect("batch capacity");
        prepared.push();
        let overflow: [_; (CAPACITY - BATCH_WIDTH + 1) as usize] =
            array::from_fn(|index| Backend::nop(u64::MAX - index as u64));
        let queue = ring.sq();
        assert!(matches!(queue.prepare(&overflow), Err(Full)));

        let mut seen = [false; BATCH_WIDTH as usize];
        let mut done = 0;
        while done != BATCH_WIDTH {
            ring.enter()
                .try_wait(Some(&timeout))
                .expect("io_uring enter");
            ring.acquire();
            while let Some(entry) = ring.pop() {
                let parts = entry.into_parts();
                let meta = parts.flags.decode().expect("completion flags");
                assert!(parts.outcome.is_zero());
                assert!(meta.flow() == flags::Flow::Last);
                assert!(meta.buffer().is_none());
                let index = parts
                    .token
                    .checked_sub(base)
                    .expect("completion user_data precedes this batch");
                assert!(index < u64::from(BATCH_WIDTH));
                assert!(!seen[index as usize]);
                seen[index as usize] = true;
                done += 1;
            }
            ring.refresh();
        }
    }
    assert!(ring.try_close().is_ok(), "ring teardown failed");
}

#[test]
fn commit_tracks_tail() {
    const TOKEN: u64 = 0xc011_1701;

    let mut ring = try_create::<u64, 2, 4>(false).expect("ring fixture");
    assert!(matches!(
        ring.enter().try_commit(),
        Ok(enter::Progress::Idle)
    ));

    ring.sq()
        .try_one()
        .expect("nop capacity")
        .prepare(&Backend::nop(TOKEN))
        .push();
    assert!(matches!(
        ring.enter().try_commit(),
        Ok(enter::Progress::Entered)
    ));

    let timeout = Timeout::try_from(WAIT).expect("commit timeout");
    let parts = completion(&mut ring, &timeout);
    assert_eq!(parts.token, TOKEN);
    assert!(parts.outcome.is_zero());
    assert!(parts.flags.decode().expect("completion flags").flow() == flags::Flow::Last);

    assert!(matches!(
        ring.enter().try_commit(),
        Ok(enter::Progress::Idle)
    ));
    assert!(ring.try_close().is_ok(), "ring teardown failed");
}

#[test]
fn large_backing_reopens() {
    let timeout = Timeout::try_from(WAIT).expect("reopen timeout");
    for sequence in 0..8 {
        let mut ring = try_create::<u64, 8192, 65536>(false).expect("large backing");
        let entry = Backend::nop(sequence);
        let vacancy = ring.sq().try_one().expect("large ring submission");
        vacancy.prepare(&entry).push();
        let parts = completion(&mut ring, &timeout);
        assert_eq!(parts.token, sequence);
        assert!(parts.outcome.is_zero());
        assert!(parts.flags.decode().expect("completion flags").flow() == flags::Flow::Last);
        assert!(ring.try_close().is_ok(), "large backing closes");
    }
}

#[test]
fn inspection_retains_head() {
    let mut ring = try_create::<u64, 1, 2>(false).expect("ring fixture");
    let timeout = Timeout::try_from(WAIT).expect("inspection timeout");
    for token in 0..16 {
        let entry = Backend::nop(token);
        let vacancy = ring
            .sq()
            .try_acquire()
            .expect("acquired submission capacity");
        vacancy.prepare(&entry).push();
        assert!(matches!(
            ring.sq().try_acquire(),
            Err(admit::Error::Full(Full))
        ));
        ring.enter()
            .try_wait(Some(&timeout))
            .expect("submitted completion");
        let mut queue = ring.completion();
        assert_eq!(queue.len().get(), 0);
        assert_eq!(queue.available().get(), 1);
        {
            let head = queue.front().expect("published completion");
            let parts = head.parts();
            assert_eq!(parts.token, token);
            assert!(parts.outcome.is_zero());
        }
        assert_eq!(queue.len().get(), 0);
        assert_eq!(queue.available().get(), 1);
        let head = queue.front().expect("inspection retained the completion");
        assert_eq!(head.parts().token, token);
        head.commit();
        assert_eq!(queue.available().get(), 0);
        assert!(queue.front().is_none());
    }
    assert!(ring.try_close().is_ok());
}

#[test]
fn late_cancel() {
    use std::time::Instant;

    let mut ring = try_create::<u64, 1, 2>(false).expect("ring fixture");
    let timeout = Timeout::try_from(WAIT).expect("late cancel timeout");
    let target = 7;
    let cancel = 8;
    ring.sq()
        .try_push(&[Backend::nop(target)])
        .expect("fill SQ");
    assert!(matches!(ring.sq().try_one(), Err(admit::Error::Full(Full))));
    ring.enter().try_wait(Some(&timeout)).expect("complete NOP");
    assert_eq!(ring.completion().available().get(), 1);
    ring.sq()
        .try_acquire()
        .expect("reuse SQ slot")
        .cancel::<false>(target, cancel)
        .expect("cancel completed request");
    let deadline = Instant::now() + Duration::from_secs(1);
    while ring.completion().available().get() < 2 {
        assert!(Instant::now() < deadline, "cancel deadline");
        ring.enter().try_wait(Some(&timeout)).expect("cancel CQE");
    }
    let mut queue = ring.completion();
    for (token, outcome) in [(target, Ok(())), (cancel, Err(Errno::NOT_FOUND))] {
        let head = queue.front().expect("unread completion");
        let parts = head.parts();
        assert_eq!(parts.token, token);
        assert_eq!(parts.outcome.unit().expect("native outcome"), outcome);
        let meta = parts.flags.decode().expect("completion flags");
        assert!(meta.flow() == flags::Flow::Last);
        assert_eq!(meta.buffer(), None);
        head.commit();
    }
    assert!(queue.front().is_none());
    assert!(ring.try_close().is_ok());
}

#[test]
fn admit_faults() {
    use dope_sys::ring::{
        create::{Cause, Error},
        prepare::Rejection,
    };

    Join::scope(
        || {
            Filter::Interrupt.install().expect("interrupt setup");
            assert!(matches!(
                try_create::<u64, 2, 4>(false),
                Err(Error::Refused(Cause::Setup(error))) if error.is_code(Errno::INTERRUPTED)
            ));
            let files = bounded::raw::U32::<1, { u32::MAX }>::exact::<4>();
            let range = Some(bounded::raw::U32::<1, { u32::MAX }>::exact::<2>());
            let mut ring = try_create::<u64, 4, 8>(false).expect("ring fixture");
            Filter::Range.install().expect("unsupported range");
            assert!(matches!(
                ring.prepare(files, range),
                Err(Rejection::Range(error)) if error.code().get() == libc::EOPNOTSUPP
            ));
            assert!(ring.try_close().is_ok());

            let mut ring = try_create::<u64, 4, 8>(false).expect("ring fixture");
            Filter::Files.install().expect("exhaust file table");
            assert!(matches!(
                ring.prepare(files, range),
                Err(Rejection::Files(error)) if error.code().get() == libc::ENFILE
            ));
            assert!(ring.try_close().is_ok());
        },
        process::STACK,
        |join| join.finish(),
    )
    .expect("isolated admission failures");
}

#[test]
fn denied_setup() {
    use dope_sys::{memory::Cleanup as _, ring::prepare::inspect::Unsupported};

    use crate::common::cleanup::{backend::Owner, schedule::Failure};

    Join::scope(
        || {
            let mut ring = try_create::<u64, 2, 4>(false).expect("ring fixture");
            let config = Owner::config();
            ring.prepare(config.files, config.range)
                .expect("sparse file table");
            Filter::Controls { enter: false }
                .install()
                .expect("deny registration");
            assert!(matches!(
                ring.inspect(),
                Err(Unsupported::Register(code)) if code.code().get() == libc::EPERM
            ));
            let mut place = mem::MaybeUninit::uninit();
            let attempt = ring
                .try_register(slot::Vacant::new(&mut place))
                .err()
                .expect("ring registration denied")
                .into_inner();
            let (reported, faults) = Failure::try_inject(|| {
                let state = attempt.try_close().err().expect("mapping retained");
                let primary = state.primary();
                assert_eq!(primary.code().get(), libc::EPERM);
                let mut place = mem::MaybeUninit::uninit();
                Failure::retry(slot::Vacant::new(&mut place).insert(state), primary)
                    .expect("registration failure retained")
            })
            .expect("two failed unmaps");
            assert_eq!(reported.map(Failure::from), faults);
        },
        process::STACK,
        |join| join.finish(),
    )
    .expect("registration cleanup on the filtered thread");
}

#[test]
fn keeps_tcp_after_denial() {
    use common::cleanup::{Host, backend::Owner};
    use dope::core::driver::result::poll::Cause;
    use dope_sys::{
        engine::{Port as _, Publish as _},
        io::socket::{accept::Batch as _, addr},
        table::token::{Codec as _, Encoded},
    };
    use std::{
        io::{Read as _, Write as _},
        net::{Ipv4Addr, TcpListener, TcpStream},
        num::NonZeroU64,
        os::fd::AsFd as _,
    };

    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("listen");
    listener.set_nonblocking(true).expect("nonblocking accept");
    let address = listener.local_addr().expect("listen address");
    let timeout = Duration::from_secs(1);
    let requests = *b"ab";
    let clients = requests.map(|byte| {
        let mut client = TcpStream::connect_timeout(&address, timeout).expect("queued connection");
        client.write_all(&[byte]).expect("request");
        client
    });
    let denied = Errno::try_from(libc::EPERM).expect("permission denied");
    let mut outputs = [true, false].map(|deny| {
        let listener = listener.try_clone().expect("worker listener");
        let (output, result) = Join::scope(
            move || {
                let mut owner = Owner::try_ready().expect("worker ring");
                let batch = Backend::batch().expect("batch accept");
                let token = Encoded::<Host>::flight(NonZeroU64::MIN);
                let slot = owner.ring.submission().try_one().expect("listener poll");
                slot.poll(&Poll::new(
                    register::Source::new(listener.as_fd(), register::Interest::Readable),
                    token,
                ));
                owner.ring.try_wait(Some(timeout)).expect("poll listener");
                owner.ring.snapshot();
                let ready = owner.ring.pop().expect("listener ready").raw.into_parts();
                assert_eq!(ready.token, token);
                assert_eq!(ready.outcome, Outcome::new(i32::from(libc::POLLIN)));
                assert!(ready.flags.decode().expect("poll flags").flow() == flags::Flow::Last);
                let fd = Backend::accept(batch, listener.as_fd(), addr::Output::NONE)
                    .expect("accept queued connection");
                let mut stream = TcpStream::from(fd);
                stream
                    .set_read_timeout(Some(timeout))
                    .expect("read deadline");
                let mut request = [0];
                stream.read_exact(&mut request).expect("request");
                stream.write_all(&request).expect("response");
                if deny {
                    Filter::Cancel.install().expect("deny only sync cancel");
                }
                let result = owner
                    .ring
                    .cancel_all()
                    .map_err(|(error, [])| Cause::from(error));
                assert!(owner.try_stop().is_ok(), "idle worker cleanup");
                (request[0], result)
            },
            process::STACK,
            |join| join.finish(),
        )
        .expect("worker join");
        assert_eq!(
            result,
            if deny {
                Err(Cause::Cancel(denied))
            } else {
                Ok(())
            }
        );
        output
    });
    outputs.sort_unstable();
    assert_eq!(outputs, requests);
    for (mut client, expected) in clients.into_iter().zip(requests) {
        client
            .set_read_timeout(Some(timeout))
            .expect("reply deadline");
        let mut reply = [0];
        client.read_exact(&mut reply).expect("response");
        assert_eq!(reply, [expected]);
    }
}
