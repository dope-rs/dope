use dope::core::executor::{Build as _, session::Session};
pub mod common;

use common::{
    peer, recovery, retry,
    runtime::loopback,
    suite::{
        owners::{Capture, Events},
        peers::tls,
    },
};
use dope::{
    core::{
        control,
        driver::{
            route,
            settings::{self, claim::Needs},
        },
        io::datagram::payload::Len,
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::{
        Mutation, State, id,
        life::tls::clients,
        stream::{
            Error, SendOutcome, event,
            recv::hold,
            resident::{Attach, Bind, Fault, Local, Origin, Release},
        },
    },
    errors::{self, Code},
    proto::param,
    runtime::{
        endpoint::{Endpoint, client, config::Config, server},
        receive,
    },
    stream::{
        release,
        send::{self, admit},
    },
    wire::{
        stream::{Direction, Id},
        varint::VarInt,
    },
};
use dope_test::harness::scenario::TIMEOUT;
use dope_tls::config;
use o3::buffer::{self, resident, segments, storage};
use std::{convert::Infallible, net::SocketAddr, time::Duration};

enum Pending {
    Start,
    Empty(Id),
    First {
        id: Id,
        read: usize,
        binding: Option<(Origin, Local)>,
    },
    Second {
        id: Id,
        origin: Origin,
        retired: Local,
        read: usize,
    },
    RetainedStart,
    Resets {
        inline: Id,
        owned: Id,
    },
    Owned {
        id: Id,
        resident: usize,
        read: usize,
    },
    Bidi {
        request: Id,
        reverse: Id,
        inbound: usize,
        outbound: usize,
    },
    Reply {
        request: Id,
        reverse: Id,
        read: usize,
    },
    Unread(Id),
    ResetUnread(Id),
    Stop {
        id: Id,
        other: Id,
    },
    Live {
        id: Id,
        read: usize,
    },
    Unwanted(Id),
    StopData(Id),
    TerminalHeld {
        id: Id,
        read: usize,
    },
    TerminalCredit {
        id: Id,
        read: usize,
    },
    Retained {
        id: Id,
        read: usize,
        grants: u8,
        resident: usize,
        held: Vec<hold::Detached<Vec<u8>>>,
    },
}

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
#[coordinate]
struct App<'case: 'd, 'd> {
    #[pin]
    #[app(control)]
    server: Endpoint<'d, 0, &'case mut Events>,
    #[pin]
    #[app(control)]
    client: Endpoint<'d, 1, Capture<'case>>,
    #[dispatcher(state)]
    key: Option<id::Handle<id::Driver<'d>, 1>>,
    #[dispatcher(state)]
    connect: Option<(SocketAddr, clients::Authority, param::Set)>,
    #[dispatcher(state)]
    pending: Option<Pending>,
    #[dispatcher(state)]
    stop: Option<shutdown::Trigger>,
}

impl<'case: 'd, 'd> App<'case, 'd> {
    fn coordinate(mut this: app_coord::Fields<'_, 'case, 'd>) -> control::Flow {
        if this.stop.is_none() {
            return control::Flow::Idle;
        }
        if matches!(&this.server.handler().0, Some(Err(_))) {
            this.stop
                .take()
                .expect("one shutdown")
                .fire()
                .expect("shutdown");
            return control::Flow::Idle;
        }
        let now = this.step.now();
        if let Some((peer, auth, params)) = this.connect.take() {
            *this.key = Some(
                this.client
                    .connect(now, peer, &auth, params, vec![0x42; 8])
                    .expect("client connection"),
            );
        }
        let Some(key) = *this.key else {
            return control::Flow::Idle;
        };
        let other = this.server.sole();
        let Some(step) = this.pending.take() else {
            let client = this.client.with_conn(now, key, |result| result.map(drop));
            assert!(matches!(
                client,
                Err(errors::Access::Closed | errors::Access::InvalidHandle)
            ));
            if let Some(handle) = other {
                let server = this
                    .server
                    .with_conn(now, handle, |result| result.map(drop));
                assert!(matches!(
                    server,
                    Ok(()) | Err(errors::Access::Closed | errors::Access::InvalidHandle)
                ));
            }
            if client == Err(errors::Access::InvalidHandle)
                && other.is_none()
                && matches!(&this.server.handler().0, Some(Ok(())))
            {
                this.stop
                    .take()
                    .expect("one shutdown")
                    .fire()
                    .expect("shutdown");
            }
            return control::Flow::Idle;
        };
        let Some(other) = other else {
            *this.pending = Some(step);
            return control::Flow::Idle;
        };
        let pending = &mut *this.pending;
        if !matches!(
            step,
            Pending::Resets { .. }
                | Pending::Bidi { .. }
                | Pending::Reply { .. }
                | Pending::Stop { .. }
                | Pending::Unwanted(_)
                | Pending::StopData(_)
        ) {
            this.client.with_conn(now, key, |result| {
                let mut conn = result.expect("client connection");
                while let Some(event) = conn.poll_event() {
                    assert!(matches!(event, event::Item::Writable));
                }
            });
        }
        let client = &mut this.client;
        this.server
            .select_application(now, other)
            .expect("server connection and retained state")
            .run(|terminal, mut conn| match step {
                Pending::Start => {
                    client.with_conn(now, key, |result| {
                        let mut conn = result.expect("client connection");
                        if conn.view().is_ready() {
                            let stream = conn.open_uni().expect("empty stream");
                            assert!(matches!(
                                conn.view().is_recv_eof(stream.id()),
                                Err(Error::InvalidDirection)
                            ));
                            assert!(matches!(
                                conn.resolve_recv(stream.id()),
                                Err(Error::InvalidDirection)
                            ));
                            conn.finish(stream).expect("empty FIN");
                            *pending = Some(Pending::Empty(stream.id()));
                        } else {
                            *pending = Some(Pending::Start);
                        }
                    });
                }
                Pending::Empty(id) => {
                    assert!(matches!(
                        conn.view().is_send_open(id),
                        Err(Error::InvalidDirection)
                    ));
                    assert!(matches!(
                        conn.resolve_send(id),
                        Err(Error::InvalidDirection)
                    ));
                    let Some(handle) = conn.resident_handle(id) else {
                        *pending = Some(Pending::Empty(id));
                        return;
                    };
                    assert!(conn.try_attach(handle) == Ok(Attach::Added));
                    let (held, eof) = conn.try_hold_eof(handle).expect("admitted resident");
                    assert!(held.is_none() && eof);
                    while let Some(event) = conn.poll_event() {
                        assert!(
                            matches!(event, event::Item::Writable),
                            "consumed FIN is not readable"
                        );
                    }
                    assert!(conn.try_release(handle).is_ok());
                    client.with_conn(now, key, |result| {
                        let mut conn = result.expect("client connection");
                        let stream = conn.open_uni().expect("first stream");
                        conn.send(stream, b"first").expect("first payload");
                        conn.finish(stream).expect("first FIN");
                        *pending = Some(Pending::First {
                            id: stream.id(),
                            read: 0,
                            binding: None,
                        });
                    });
                }
                Pending::First {
                    id: first,
                    mut read,
                    mut binding,
                } => {
                    let stream = loop {
                        match conn.poll_event() {
                            Some(event::Item::Writable) => {}
                            None => {
                                *pending = Some(Pending::First {
                                    id: first,
                                    read,
                                    binding,
                                });
                                return;
                            }
                            event => {
                                break match event {
                                    Some(event::Item::Readable { id }) => Some(id),
                                    _ => None,
                                }
                                .expect("first server event must be readable");
                            }
                        }
                    };
                    assert_eq!(stream.id(), first);
                    let handle = match binding {
                        Some((origin, local)) => {
                            let owner = conn.resident_owner(origin).expect("resident origin");
                            conn.bind_resident(owner, local)
                                .expect("same resident generation")
                        }
                        None => {
                            let handle =
                                conn.resident_handle(first).expect("first resident handle");
                            assert!(conn.try_attach(handle) == Ok(Attach::Added));
                            assert!(conn.try_bind(handle, 17) == Ok(Bind::Added));
                            binding = Some((conn.resident_origin(), handle.local()));
                            handle
                        }
                    };
                    if read == 0 {
                        assert!(!conn.is_recv_eof(stream));
                    }
                    loop {
                        let (held, eof) = conn.try_hold_eof(handle).expect("resident stream");
                        if let Some(held) = held {
                            let bytes = held.as_ref();
                            assert!(!bytes.is_empty(), "positive receive payload");
                            let len = bytes.len();
                            let end = read + len;
                            assert_eq!(b"first".get(read..end), Some(bytes));
                            read = end;
                            if eof {
                                assert!(matches!(conn.try_hold_eof(handle), Ok((None, true))));
                            }
                            let held = held.detach(&mut conn);
                            let held = client.with_conn(now, key, |result| {
                                let mut foreign = result.expect("other live connection");
                                let error = held
                                    .release(&mut foreign)
                                    .err()
                                    .expect("foreign connection preserves the receipt");
                                assert_eq!(error.kind(), hold::ErrorKind::ForeignConnection);
                                error.into_inner()
                            });
                            assert_eq!(held.as_ref(), &b"first"[read - len..read]);
                            let (buffer, credit) = held.into_parts();
                            let credit = credit
                                .release_conn(&mut conn)
                                .map_err(|error| error.kind())
                                .expect("same connection returns connection credit");
                            let credit = client.with_conn(now, key, |result| {
                                let mut foreign = result.expect("other live connection");
                                let error = credit
                                    .release(&mut foreign)
                                    .err()
                                    .expect("foreign connection preserves stream credit");
                                assert_eq!(error.kind(), hold::ErrorKind::ForeignConnection);
                                error.into_inner()
                            });
                            assert_eq!(credit.len(), len);
                            credit
                                .release(&mut conn)
                                .map_err(|error| error.kind())
                                .expect("same connection returns stream credit");
                            assert_eq!(buffer.as_slice(), &b"first"[read - len..read]);
                        } else if !eof {
                            *pending = Some(Pending::First {
                                id: first,
                                read,
                                binding,
                            });
                            return;
                        }
                        if eof {
                            assert_eq!(read, b"first".len());
                            assert!(conn.is_recv_eof(stream));
                            assert!(matches!(conn.try_hold_eof(handle), Ok((None, true))));
                            let (origin, local) = binding.expect("attached resident");
                            assert!(
                                conn.try_retire(handle, 18)
                                    == Err(Fault::Bound {
                                        local,
                                        expected: 18,
                                        actual: 17,
                                    })
                            );
                            assert!(conn.try_slot(handle) == Ok(Some(17)));
                            assert!(conn.try_retire(handle, 17).is_ok());
                            assert!(matches!(
                                conn.try_hold_eof(handle),
                                Err(stale) if stale.local() == local && stale.actual().is_none()
                            ));
                            client.with_conn(now, key, |result| {
                                let mut conn = result.expect("client connection");
                                let stream = conn.open_uni().expect("second stream");
                                conn.send(stream, b"second").expect("second payload");
                                *pending = Some(Pending::Second {
                                    id: stream.id(),
                                    origin,
                                    retired: local,
                                    read: 0,
                                });
                            });
                            return;
                        }
                    }
                }
                Pending::Second {
                    id: second,
                    origin,
                    retired,
                    mut read,
                } => {
                    let stream = loop {
                        match conn.poll_event() {
                            Some(event::Item::Writable) => {}
                            None => {
                                *pending = Some(Pending::Second {
                                    id: second,
                                    origin,
                                    retired,
                                    read,
                                });
                                return;
                            }
                            event => {
                                break match event {
                                    Some(event::Item::Readable { id }) => Some(id),
                                    _ => None,
                                }
                                .expect("second server event must be readable");
                            }
                        }
                    };
                    assert_eq!(stream.id(), second);
                    let handle = conn
                        .resident_handle(second)
                        .expect("second resident handle");
                    if read == 0 {
                        let reused = handle.local().key();
                        assert_eq!(reused.raw().get() as u32, retired.key().raw().get() as u32);
                        assert_ne!(reused.raw().get() >> 32, retired.key().raw().get() >> 32);
                        let owner = conn.resident_owner(origin).expect("resident origin");
                        assert!(matches!(
                            conn.bind_resident(owner, retired),
                            Err(stale) if stale.local() == retired && stale.actual().is_none()
                        ));
                        assert!(conn.try_slot(handle) == Ok(None));
                    }
                    loop {
                        let (held, eof) = conn.hold_eof(stream);
                        assert!(!eof);
                        let Some(held) = held else {
                            *pending = Some(Pending::Second {
                                id: second,
                                origin,
                                retired,
                                read,
                            });
                            return;
                        };
                        let bytes = held.as_ref();
                        assert!(!bytes.is_empty(), "positive receive payload");
                        let end = read + bytes.len();
                        assert_eq!(b"second".get(read..end), Some(bytes));
                        read = end;
                        if read == b"second".len() {
                            assert!(matches!(conn.try_hold_eof(handle), Ok((None, false))));
                        }
                        held.release(&mut conn);
                        if read == b"second".len() {
                            *pending = Some(Pending::RetainedStart);
                            return;
                        }
                    }
                }
                Pending::RetainedStart => {
                    if client
                        .inspect(key)
                        .expect("client connection")
                        .2
                        .charge()
                        .wire_bytes
                        != 0
                    {
                        *pending = Some(Pending::RetainedStart);
                        return;
                    }
                    let mut first = Vec::with_capacity(2400);
                    first.extend_from_slice(&[0x31; 2400]);
                    let first =
                        storage::Shared::try_from(&mut first).expect("first retained owner");
                    let mut second = Vec::with_capacity(96);
                    second.extend_from_slice(&[0x32; 23]);
                    let second =
                        storage::Shared::try_from(&mut second).expect("second retained owner");
                    let resident =
                        buffer::Residency::resident(&first) + buffer::Residency::resident(&second);
                    let mut source =
                        segments::raw::Data::<'_, (), Infallible>::new(storage::Shared::<
                            resident::State<'_>,
                        >::from(
                            first
                        ));
                    let second = segments::raw::Data::new(
                        storage::Shared::<resident::State<'_>>::from(second),
                    )
                    .expect("nonempty second retained owner");
                    assert!(segments::raw::Data::try_extend(&mut source, second).is_ok());
                    let parts = (
                        send::Buffer::inline(b"inline-prefix").expect("inline prefix"),
                        Some(send::Buffer::Retained(
                            source.expect("nonempty retained owners"),
                        )),
                        send::Boundary::End,
                    );
                    let id = client.with_conn(now, key, |result| {
                        let mut conn = result.expect("client connection");
                        let stream = conn.open_uni().expect("retained stream");
                        assert!(matches!(
                            conn.try_send(stream, parts),
                            SendOutcome::Accepted
                        ));
                        stream.id()
                    });
                    *pending = Some(Pending::Retained {
                        id,
                        read: 0,
                        grants: 0,
                        resident,
                        held: Vec::new(),
                    });
                }
                Pending::Retained {
                    id,
                    mut read,
                    mut grants,
                    resident,
                    mut held,
                } => {
                    let stream = conn.resolve_recv(id).expect("retained receive direction");
                    loop {
                        let (part, _) = conn.hold_eof(stream);
                        let Some(part) = part else { break };
                        assert!(!part.as_ref().is_empty());
                        read += part.as_ref().len();
                        assert!(read <= b"inline-prefix".len() + 2400 + 23);
                        held.push(part.detach(&mut conn));
                    }
                    let total = b"inline-prefix".len() + 2400 + 23;
                    let view = client.inspect(key).expect("client connection").2;
                    if grants < 2 {
                        let target = (usize::from(grants) + 1) * 1200;
                        assert!(read <= target);
                        if read == target && view.charge().wire_bytes == total - target {
                            let mut receipts = 0;
                            for (source, charge, cause) in client.handler().0.iter() {
                                if source.id() == id {
                                    receipts += 1;
                                    assert!(matches!(cause, release::Cause::Acked));
                                    assert!(charge.is_empty());
                                }
                            }
                            assert!(receipts != 0, "partial ACK emits release evidence");
                            assert_eq!(view.charge().resident_bytes, resident);
                            for part in held.drain(..) {
                                assert!(part.release(&mut conn).is_ok(), "same receive origin");
                            }
                            grants += 1;
                        }
                    } else if read == total
                        && conn.is_recv_eof(stream)
                        && view.is_send_complete(id) == Ok(true)
                    {
                        assert_eq!(view.charge().wire_bytes, 0);
                        assert_eq!(view.charge().resident_bytes, 0);
                        let (mut logical, mut physical, mut owners) = (0, 0, 0);
                        for (source, charge, cause) in client.handler().0.iter() {
                            if source.id() == id {
                                assert!(matches!(cause, release::Cause::Acked));
                                logical += charge.logical_bytes;
                                physical += charge.resident_bytes;
                                owners += charge.owners;
                            }
                        }
                        assert_eq!((logical, physical, owners), (2400 + 23, resident, 2));
                        for part in held {
                            assert!(part.release(&mut conn).is_ok(), "same receive origin");
                        }
                        let foreign = conn.resident_origin();
                        let (origin, local) = client.with_conn(now, key, |result| {
                            let mut conn = result.expect("client connection");
                            let origin = conn.resident_origin();
                            assert!(origin != foreign);
                            assert!(conn.resident_owner(foreign).is_err());
                            let handle = conn
                                .open_handle(Direction::Bidi)
                                .expect("resident send stream");
                            assert!(conn.try_attach(handle) == Ok(Attach::Added));
                            assert!(conn.try_attach(handle) == Ok(Attach::Present));
                            assert!(conn.try_release(handle) == Ok(Release::Unbound));
                            assert!(conn.try_slot(handle) == Ok(None));
                            assert!(conn.try_bind(handle, 17) == Ok(Bind::Added));
                            assert!(conn.try_slot(handle) == Ok(Some(17)));
                            assert!(conn.try_bind(handle, 17) == Ok(Bind::Present));
                            let fault = Fault::Bound {
                                local: handle.local(),
                                expected: 18,
                                actual: 17,
                            };
                            assert!(conn.try_bind(handle, 18) == Err(fault));
                            assert!(
                                conn.try_unbind(handle, 18)
                                    == Err(Fault::Bound {
                                        local: handle.local(),
                                        expected: 18,
                                        actual: 17,
                                    })
                            );
                            assert!(conn.try_unbind(handle, 17).is_ok());
                            assert!(conn.try_slot(handle) == Ok(None));
                            (origin, handle.local())
                        });
                        let resets = client.with_conn(now, key, |result| {
                            let mut conn = result.expect("client connection");
                            let owner = conn.resident_owner(origin).expect("same resident origin");
                            let handle = conn
                                .bind_resident(owner, local)
                                .expect("resident remains live after unbind");
                            let send = conn
                                .resolve_send(local.id())
                                .expect("inline send direction");
                            assert_eq!(conn.view().buffered(local.id()), Ok(0));
                            assert_eq!(conn.view().is_send_open(local.id()), Ok(true));
                            let inline = (
                                send::Buffer::inline(b"inline-only").expect("inline payload"),
                                None,
                                send::Boundary::More,
                            );
                            match conn.try_write(handle, inline) {
                                admit::Outcome::Admitted(admitted) => admitted.commit(),
                                _ => panic!("inline admission"),
                            }
                            let owned = conn
                                .open_handle(Direction::Uni)
                                .expect("owned reset stream");
                            let bytes = vec![0xa5; 257];
                            let capacity = bytes.capacity();
                            let parts = (send::Buffer::Owned(bytes), None, send::Boundary::More);
                            match conn.try_write(owned, parts) {
                                admit::Outcome::Admitted(admitted) => admitted.commit(),
                                _ => panic!("owned admission"),
                            }
                            assert_eq!(conn.view().buffered(local.id()), Ok(11));
                            assert_eq!(conn.view().buffered(owned.local().id()), Ok(257));
                            let mut releases = Vec::new();
                            assert!(
                                conn.try_reset(
                                    handle,
                                    Code::from_u8(0x11),
                                    &mut Capture(&mut releases)
                                )
                                .is_ok()
                            );
                            assert_eq!(
                                conn.send(send, b"late"),
                                Err(Error::Discarded(admit::Cause::Reset))
                            );
                            assert_eq!(conn.send(send, &[]), Ok(()));
                            conn.finish(send).expect("reset finish is inert");
                            conn.reset(send, Code::from_u8(0x11))
                                .expect("repeat reset is inert");
                            assert_eq!(conn.view().buffered(local.id()), Ok(0));
                            assert_eq!(conn.view().buffered(owned.local().id()), Ok(257));
                            assert_eq!(conn.view().is_send_open(local.id()), Ok(false));
                            assert_eq!(conn.view().is_send_open(owned.local().id()), Ok(true));
                            assert_eq!(releases.len(), 1);
                            let (source, charge, cause) = releases[0];
                            assert!(source.id() == local.id());
                            assert!(matches!(cause, release::Cause::Reset));
                            assert!(charge.is_empty());
                            for _ in 0..2 {
                                assert!(
                                    conn.try_reset(owned, Code::MAX, &mut Capture(&mut releases))
                                        .is_ok()
                                );
                            }
                            assert_eq!(releases.len(), 2, "repeat RESET releases no second owner");
                            let (source, charge, cause) = releases[1];
                            assert!(source.id() == owned.local().id());
                            assert!(matches!(cause, release::Cause::Reset));
                            assert_eq!(
                                (charge.logical_bytes, charge.resident_bytes, charge.owners),
                                (257, capacity, 1),
                            );
                            assert_eq!(conn.view().is_send_complete(local.id()), Ok(false));
                            assert_eq!(conn.view().is_send_complete(owned.local().id()), Ok(false));
                            (local.id(), owned.local().id())
                        });
                        *pending = Some(Pending::Resets {
                            inline: resets.0,
                            owned: resets.1,
                        });
                        return;
                    }
                    *pending = Some(Pending::Retained {
                        id,
                        read,
                        grants,
                        resident,
                        held,
                    });
                }
                Pending::Resets { inline, owned } => {
                    let complete = client.with_conn(now, key, |result| {
                        let conn = result.expect("client connection");
                        if conn.view().is_send_complete(inline) != Ok(true)
                            || conn.view().is_send_complete(owned) != Ok(true)
                        {
                            return false;
                        }
                        assert!(
                            !conn.view().has_events(),
                            "RESET retirement posts no stream event"
                        );
                        true
                    });
                    if !complete {
                        *pending = Some(Pending::Resets { inline, owned });
                        return;
                    }
                    for id in [inline, owned] {
                        let mut receipts = 0;
                        for (source, charge, cause) in client.handler().0.iter() {
                            if source.id() == id {
                                assert!(matches!(cause, release::Cause::ResetAcked));
                                assert!(charge.is_empty());
                                receipts += 1;
                            }
                        }
                        assert_eq!(receipts, 1, "native RESET acknowledgement retires once");
                    }
                    loop {
                        match conn.poll_event() {
                            Some(event::Item::Reset {
                                id,
                                error_code: code,
                            }) if id.id() == owned => {
                                assert_eq!(code, Code::MAX);
                                break;
                            }
                            Some(_) => {}
                            None => panic!("maximum RESET code reached the original receiver"),
                        }
                    }
                    while conn.poll_event().is_some() {}
                    let (id, resident) = client.with_conn(now, key, |result| {
                        let mut conn = result.expect("client connection");
                        let stream = conn.open_uni().expect("owned stream");
                        let bytes = vec![0x5a; 257];
                        let resident = bytes.capacity();
                        assert!(matches!(
                            conn.try_send(stream, send::Buffer::Owned(bytes)),
                            SendOutcome::Accepted,
                        ));
                        (stream.id(), resident)
                    });
                    *pending = Some(Pending::Owned {
                        id,
                        resident,
                        read: 0,
                    });
                }
                Pending::Owned {
                    id,
                    resident,
                    mut read,
                } => {
                    while let Some(event) = conn.poll_event() {
                        match event {
                            event::Item::Writable => {}
                            event::Item::Readable { id: actual } => {
                                assert_eq!(actual.id(), id);
                                while let (Some(held), _) = conn.hold_eof(actual) {
                                    let bytes = held.as_ref();
                                    let end = read + bytes.len();
                                    assert_eq!([0x5a; 257].get(read..end), Some(bytes));
                                    read = end;
                                    held.release(&mut conn);
                                }
                            }
                            _ => panic!("owned receive event"),
                        }
                    }
                    if read != 257
                        || client
                            .inspect(key)
                            .expect("client connection")
                            .2
                            .charge()
                            .wire_bytes
                            != 0
                    {
                        *pending = Some(Pending::Owned { id, resident, read });
                        return;
                    }
                    let mut returned = 0;
                    for (source, charge, cause) in client.handler().0.iter() {
                        if source.id() == id {
                            assert!(matches!(cause, release::Cause::Acked));
                            if !charge.is_empty() {
                                assert_eq!(
                                    (charge.logical_bytes, charge.resident_bytes, charge.owners),
                                    (257, resident, 1),
                                );
                                returned += 1;
                            }
                        }
                    }
                    assert_eq!(returned, 1, "Owned backing is returned exactly once");
                    let request = client.with_conn(now, key, |result| {
                        let mut conn = result.expect("client connection");
                        let stream = conn.open_bidi().expect("client Bidi");
                        conn.send(stream.send(), b"request").expect("request bytes");
                        conn.finish(stream.send()).expect("request FIN");
                        assert_eq!(
                            conn.send(stream.send(), b"late"),
                            Err(Error::Discarded(admit::Cause::Finished)),
                        );
                        assert_eq!(conn.send(stream.send(), &[]), Ok(()));
                        conn.finish(stream.send()).expect("repeat FIN is inert");
                        stream.id()
                    });
                    let reverse = conn.open_bidi().expect("server Bidi");
                    assert!(matches!(
                        conn.try_send(
                            reverse.send(),
                            send::Buffer::inline(b"frame-").expect("inline prefix")
                        ),
                        SendOutcome::Accepted,
                    ));
                    let body = segments::raw::Data::<'_, (), Infallible>::new(storage::Shared::<
                        resident::State<'_>,
                    >::from(
                        storage::Shared::try_copy(b"body").expect("retained body"),
                    ))
                    .expect("nonempty retained body");
                    assert!(matches!(
                        conn.try_send(reverse.send(), send::Buffer::Retained(body)),
                        SendOutcome::Accepted,
                    ));
                    conn.finish(reverse.send()).expect("reverse FIN");
                    *pending = Some(Pending::Bidi {
                        request,
                        reverse: reverse.id(),
                        inbound: 0,
                        outbound: 0,
                    });
                }
                Pending::Bidi {
                    request,
                    reverse,
                    mut inbound,
                    mut outbound,
                } => {
                    while let Some(event) = conn.poll_event() {
                        match event {
                            event::Item::Writable => {}
                            event::Item::Readable { id } => {
                                assert_eq!(id.id(), request);
                                while let (Some(held), _) = conn.hold_eof(id) {
                                    let bytes = held.as_ref();
                                    let end = inbound + bytes.len();
                                    assert_eq!(b"request".get(inbound..end), Some(bytes));
                                    inbound = end;
                                    held.release(&mut conn);
                                }
                            }
                            _ => panic!("request event"),
                        }
                    }
                    let received = conn.resolve_recv(request).expect("request direction");
                    let fin = conn.is_recv_eof(received);
                    let otherfin = client.with_conn(now, key, |result| {
                        let mut conn = result.expect("client connection");
                        while let Some(event) = conn.poll_event() {
                            match event {
                                event::Item::Writable => {}
                                event::Item::Readable { id } => {
                                    assert_eq!(id.id(), reverse);
                                    while let (Some(held), _) = conn.hold_eof(id) {
                                        let bytes = held.as_ref();
                                        let end = outbound + bytes.len();
                                        assert_eq!(b"frame-body".get(outbound..end), Some(bytes));
                                        outbound = end;
                                        held.release(&mut conn);
                                    }
                                }
                                _ => panic!("reverse event"),
                            }
                        }
                        let received = conn.resolve_recv(reverse).expect("reverse direction");
                        conn.is_recv_eof(received)
                    });
                    if !fin || !otherfin {
                        *pending = Some(Pending::Bidi {
                            request,
                            reverse,
                            inbound,
                            outbound,
                        });
                        return;
                    }
                    assert_eq!(inbound, b"request".len());
                    assert_eq!(outbound, b"frame-body".len());
                    let send = conn.resolve_send(request).expect("live opposite half");
                    conn.send(send, b"response")
                        .expect("retired receive leaves send open");
                    conn.finish(send).expect("response FIN");
                    *pending = Some(Pending::Reply {
                        request,
                        reverse,
                        read: 0,
                    });
                }
                Pending::Reply {
                    request,
                    reverse,
                    mut read,
                } => {
                    let received = client.with_conn(now, key, |result| {
                        let mut conn = result.expect("client connection");
                        while let Some(event) = conn.poll_event() {
                            match event {
                                event::Item::Writable => {}
                                event::Item::Readable { id } => {
                                    assert_eq!(id.id(), request);
                                    while let (Some(held), _) = conn.hold_eof(id) {
                                        let bytes = held.as_ref();
                                        let end = read + bytes.len();
                                        assert_eq!(b"response".get(read..end), Some(bytes));
                                        read = end;
                                        held.release(&mut conn);
                                    }
                                }
                                _ => panic!("response event"),
                            }
                        }
                        let receive = conn.resolve_recv(request).expect("response direction");
                        conn.is_recv_eof(receive)
                            && conn.view().is_send_complete(request) == Ok(true)
                    });
                    if !received
                        || conn.view().is_send_complete(request) != Ok(true)
                        || conn.view().is_send_complete(reverse) != Ok(true)
                    {
                        *pending = Some(Pending::Reply {
                            request,
                            reverse,
                            read,
                        });
                        return;
                    }
                    assert_eq!(read, b"response".len());
                    let send = conn.resolve_send(request).expect("retired peer Bidi");
                    let late = (
                        send::Buffer::Owned(vec![0x7e; 33]),
                        None,
                        send::Boundary::More,
                    );
                    match conn.try_admit(send, late) {
                        admit::Outcome::Discarded(discard) => {
                            assert_eq!(discard.cause(), admit::Cause::PeerRetired);
                            discard.commit();
                        }
                        _ => panic!("retired admission"),
                    }
                    assert_eq!(conn.view().charge().wire_bytes, 0);
                    assert_eq!(conn.view().stream_resident(), 0);
                    while conn.poll_event().is_some() {}
                    let id = client.with_conn(now, key, |result| {
                        let mut conn = result.expect("client connection");
                        let stream = conn.open_bidi().expect("unread stream");
                        conn.send(stream.send(), b"partial")
                            .expect("unread payload");
                        stream.id()
                    });
                    *pending = Some(Pending::Unread(id));
                }
                Pending::Unread(id) => {
                    if !conn.view().has_events() {
                        *pending = Some(Pending::Unread(id));
                        return;
                    }
                    client.with_conn(now, key, |result| {
                        let mut conn = result.expect("client connection");
                        let stream = conn.resolve_send(id).expect("unread send direction");
                        conn.reset(stream, Code::from_u8(0x51))
                            .expect("reset unread payload");
                    });
                    *pending = Some(Pending::ResetUnread(id));
                }
                Pending::ResetUnread(id) => {
                    if client
                        .inspect(key)
                        .expect("client connection")
                        .2
                        .is_send_complete(id)
                        != Ok(true)
                    {
                        *pending = Some(Pending::ResetUnread(id));
                        return;
                    }
                    assert!(matches!(
                        conn.poll_event(),
                        Some(event::Item::Reset { id: actual, error_code: code })
                            if actual.id() == id && code == Code::from_u8(0x51)
                    ));
                    assert!(
                        conn.poll_event().is_none(),
                        "RESET replaces the pending Readable"
                    );
                    let (id, other) = client.with_conn(now, key, |result| {
                        let mut conn = result.expect("client connection");
                        let first = conn.open_bidi().expect("stopped stream");
                        let other = conn.open_bidi().expect("unrelated stream");
                        conn.stop(first.receive(), Code::from_u8(0x95))
                            .expect("STOP before peer data");
                        conn.send(other.send(), b"live").expect("unrelated payload");
                        assert_eq!(conn.view().is_send_open(first.id()), Ok(true));
                        (first.id(), other.id())
                    });
                    assert_eq!(conn.view().is_send_open(id), Ok(false));
                    assert_eq!(conn.view().is_send_complete(id), Ok(false));
                    *pending = Some(Pending::Stop { id, other });
                }
                Pending::Stop { id, other } => {
                    if conn.view().is_send_complete(id) != Ok(true) {
                        *pending = Some(Pending::Stop { id, other });
                        return;
                    }
                    let mut stopped = 0;
                    let mut read = 0;
                    while let Some(event) = conn.poll_event() {
                        match event {
                            event::Item::Writable => {}
                            event::Item::Stopped {
                                id: actual,
                                error_code: code,
                            } => {
                                assert_eq!(actual.id(), id);
                                assert_eq!(code, Code::from_u8(0x95));
                                stopped += 1;
                            }
                            event::Item::Readable { id: actual } => {
                                assert_eq!(actual.id(), other);
                                while let (Some(held), _) = conn.hold_eof(actual) {
                                    let bytes = held.as_ref();
                                    let end = read + bytes.len();
                                    assert_eq!(b"live".get(read..end), Some(bytes));
                                    read = end;
                                    held.release(&mut conn);
                                }
                            }
                            _ => panic!("stopped peer event"),
                        }
                    }
                    assert_eq!(stopped, 1);
                    let send = conn.resolve_send(id).expect("retired stopped direction");
                    assert_eq!(
                        conn.send(send, b"late"),
                        Err(Error::Discarded(admit::Cause::PeerRetired))
                    );
                    assert_eq!(conn.send(send, &[]), Ok(()));
                    conn.finish(send).expect("retired finish is inert");
                    conn.reset(send, Code::from_u8(0x95))
                        .expect("retired reset is inert");
                    assert_eq!(conn.view().stopped(id), Ok(None));
                    assert_eq!(conn.view().is_send_open(id), Ok(false));
                    let recv = conn
                        .resolve_recv(id)
                        .expect("independent receive direction");
                    assert!(!conn.is_recv_eof(recv));
                    client.with_conn(now, key, |result| {
                        let mut conn = result.expect("client connection");
                        while conn.poll_event().is_some() {}
                    });
                    *pending = Some(Pending::Live { id: other, read });
                }
                Pending::Live { id, mut read } => {
                    while let Some(event) = conn.poll_event() {
                        match event {
                            event::Item::Writable => {}
                            event::Item::Readable { id: actual } => {
                                assert_eq!(actual.id(), id);
                                while let (Some(held), _) = conn.hold_eof(actual) {
                                    let bytes = held.as_ref();
                                    let end = read + bytes.len();
                                    assert_eq!(b"live".get(read..end), Some(bytes));
                                    read = end;
                                    held.release(&mut conn);
                                }
                            }
                            _ => panic!("unrelated stream event"),
                        }
                    }
                    if read != b"live".len() {
                        *pending = Some(Pending::Live { id, read });
                        return;
                    }
                    assert_eq!(conn.view().is_send_open(id), Ok(true));
                    assert_eq!(conn.view().is_send_complete(id), Ok(false));
                    let stream = conn.open_bidi().expect("unwanted stream");
                    conn.send(stream.send(), b"unwanted")
                        .expect("unwanted payload");
                    *pending = Some(Pending::Unwanted(stream.id()));
                }
                Pending::Unwanted(id) => {
                    let stopped = client.with_conn(now, key, |result| {
                        let mut conn = result.expect("client connection");
                        while let Some(event) = conn.poll_event() {
                            match event {
                                event::Item::Writable => {}
                                event::Item::Readable { id: actual } => {
                                    assert_eq!(actual.id(), id);
                                    conn.stop(actual, Code::from_u8(0x99))
                                        .expect("STOP received payload");
                                    return true;
                                }
                                _ => panic!("unwanted stream event"),
                            }
                        }
                        false
                    });
                    *pending = Some(if stopped {
                        Pending::StopData(id)
                    } else {
                        Pending::Unwanted(id)
                    });
                }
                Pending::StopData(id) => {
                    if conn.view().is_send_complete(id) != Ok(true) {
                        *pending = Some(Pending::StopData(id));
                        return;
                    }
                    assert!(matches!(
                        conn.poll_event(),
                        Some(event::Item::Stopped { id: actual, error_code: code })
                            if actual.id() == id && code == Code::from_u8(0x99)
                    ));
                    assert!(conn.poll_event().is_none());
                    client.with_conn(now, key, |result| {
                        let mut conn = result.expect("client connection");
                        assert!(matches!(
                            conn.poll_event(),
                            Some(event::Item::Reset { id: actual, error_code: code })
                                if actual.id() == id && code == Code::from_u8(0x99)
                        ));
                        let receive = conn.resolve_recv(id).expect("reset receive direction");
                        assert!(conn.is_recv_eof(receive));
                        let stream = conn.open_bidi().expect("stream before close");
                        conn.send(stream.send(), b"held")
                            .expect("outside held payload");
                        *pending = Some(Pending::TerminalHeld {
                            id: stream.id(),
                            read: 0,
                        });
                    });
                }
                Pending::TerminalHeld { id, mut read } => {
                    let stream = conn.resolve_recv(id).expect("terminal receive direction");
                    while let Some(event) = conn.poll_event() {
                        match event {
                            event::Item::Readable { id: actual } => assert_eq!(actual.id(), id),
                            event::Item::Writable => {}
                            _ => panic!("terminal receive event"),
                        }
                    }
                    loop {
                        let (part, eof) = conn.hold_eof(stream);
                        assert!(!eof);
                        let Some(part) = part else { break };
                        assert!(!part.as_ref().is_empty());
                        read += part.as_ref().len();
                        assert!(read <= 4);
                        terminal.0.push(part.detach(&mut conn));
                    }
                    if read != 4 {
                        *pending = Some(Pending::TerminalHeld { id, read });
                        return;
                    }
                    client.with_conn(now, key, |result| {
                        let mut conn = result.expect("client connection");
                        let stream = conn.resolve_send(id).expect("terminal send direction");
                        conn.send(stream, b"credit")
                            .expect("stream-only credit payload");
                    });
                    *pending = Some(Pending::TerminalCredit { id, read: 0 });
                }
                Pending::TerminalCredit { id, mut read } => {
                    let stream = conn.resolve_recv(id).expect("terminal receive direction");
                    while let Some(event) = conn.poll_event() {
                        match event {
                            event::Item::Readable { id: actual } => assert_eq!(actual.id(), id),
                            event::Item::Writable => {}
                            _ => panic!("terminal receive event"),
                        }
                    }
                    loop {
                        let (part, eof) = conn.hold_eof(stream);
                        assert!(!eof);
                        let Some(part) = part else { break };
                        assert!(!part.as_ref().is_empty());
                        read += part.as_ref().len();
                        assert!(read <= 6);
                        let (data, credit) = part.detach(&mut conn).into_parts();
                        let Ok(credit) = credit.release_conn(&mut conn) else {
                            panic!("connection credit receiver");
                        };
                        terminal.1.push((data, credit));
                    }
                    if read != 6 {
                        *pending = Some(Pending::TerminalCredit { id, read });
                        return;
                    }
                    client.with_conn(now, key, |result| {
                        let mut conn = result.expect("client connection");
                        let stream = conn.resolve_send(id).expect("stream before close");
                        let due = now
                            .try_add(Duration::from_secs(1))
                            .expect("application deadline");
                        assert!(matches!(conn.set_deadline(Some(due)), Mutation::Replaced));
                        conn.ready();
                        conn.close(Code::from_u16(401), b"expired".to_vec());
                        assert_eq!(conn.view().state(), State::Closing);
                        assert!(matches!(conn.open_bidi(), Err(Error::NotEstablished)));
                        assert_eq!(conn.send(stream, b"late"), Err(Error::NotEstablished));
                        let data = b"late".to_vec();
                        let storage = (data.as_ptr(), data.capacity());
                        assert!(matches!(
                            conn.try_datagram(data),
                            Err(errors::SendFailure::Closed(data))
                                if (data.as_ptr(), data.capacity()) == storage && data == b"late"
                        ));
                        assert!(matches!(conn.set_deadline(None), Mutation::Unchanged));
                        conn.ready();
                        assert!(matches!(conn.set_deadline(Some(due)), Mutation::Unchanged));
                    });
                    assert!(matches!(
                        client.select_application(now, key),
                        Err(errors::Access::Closed)
                    ));
                }
            });
        control::Flow::Idle
    }
}

#[test]
fn reused_slot_is_clear() {
    let (signing, key) = peer::raw(0x39).expect("identity");
    let options = peer::Config::new(1200, 1 << 20, 8, 8)
        .try_build()
        .expect("server options");
    let params = options.params().clone();
    let bind = SocketAddr::from(([127, 0, 0, 1], 0));
    let endpoint = loopback::ENDPOINT;
    let server = server::Plan::<0, receive::Copied>::new(
        bind,
        signing.server().expect("server TLS"),
        options,
        endpoint,
    )
    .expect("server plan");
    let client = client::Plan::<1>::new(bind, endpoint).expect("client plan");
    let claims = (server.as_ref(), client.as_ref());
    let settings = Needs::from_tree(&claims)
        .expect("endpoint claims")
        .apply_to(Config::driver(settings::Datagram::new(
            settings::Buffers::try_from(128_u32).expect("receive buffers"),
            Len::try_from(2048).expect("packet size"),
        )))
        .expect("driver configuration");
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let scope = recovery::executor(source, settings);
    let mut teardown = recovery::Teardown::new([route::Id::fixed::<0>(), route::Id::fixed::<1>()]);
    let mut releases = Vec::new();
    let mut events = Events(None);
    let mut driven = Ok(());
    scope
        .run(
            (),
            &mut releases,
            |releases, _, core| {
                let (server, client) = {
                    let driver = core.driver();
                    let server = server.bind(&mut events, driver).expect("server");
                    let client = client.bind(Capture(releases), driver).expect("client");
                    (server, client)
                };
                let peer = server.local_addr();
                driven = Session::run_for(
                    core,
                    App {
                        server,
                        client,
                        key: None,
                        connect: Some((peer, tls::client(key).expect("client TLS"), params)),
                        pending: Some(Pending::Start),
                        stop: Some(stop),
                    },
                    TIMEOUT,
                    |app| {
                        let result = app.run(TIMEOUT);
                        if result.is_ok() {
                            assert!(
                                app.inspect().get_ref().stop.is_none(),
                                "resident and retained steps completed"
                            );
                        }
                        match result {
                            Ok(_) => Ok(()),
                            Err(cause) => {
                                let app = app.inspect();
                                let app = app.get_ref();
                                let terminal = match &app.server.handler().0 {
                                    None => None,
                                    Some(Ok(())) => Some(true),
                                    Some(Err(_)) => Some(false),
                                };
                                Err((
                                    cause,
                                    app.pending.is_none(),
                                    app.stop.is_none(),
                                    app.client.len(),
                                    app.server.len(),
                                    terminal,
                                ))
                            }
                        }
                    },
                )
                .expect("session completion");
            },
            &mut teardown,
        )
        .as_ref()
        .map_err(|error| error.cause())
        .expect("driver retirement");
    teardown
        .verify()
        .expect("both endpoint receives retire exactly once");
    match (events.0, driven) {
        (Some(Ok(())), Ok(())) => {}
        (None, result) => panic!("terminal callback not observed: {result:?}"),
        failure => panic!("terminal close and drive: {failure:?}"),
    }
}

#[test]
fn releases_final_size_hold() {
    use common::suite::peers::packet::{self, bytes};
    use dope::core::executor::drive::{
        self,
        clock::{Bound, Span},
    };
    use dope_quic::wire::frame::{self, decode::Cursor};
    use dope_test::harness::peer::{Error, udp::Socket};

    let mut limits = peer::Config::new(5, 5, 1, 0);
    limits.local = Some([0, 0]);
    let options = limits.try_build().expect("original held limits");
    let params = options.params().clone();
    let (identity, key) = peer::raw(0x39).expect("identity");
    let config = config::raw::Identity::client(key).expect("client TLS");
    let mut peer = packet::Session::try_new(config, &params).expect("wire peer");
    let initial = peer.initial().expect("Initial");
    let plan = server::Plan::<0, receive::Copied>::new(
        retry::BIND,
        identity.server().expect("server TLS"),
        options,
        retry::ENDPOINT,
    )
    .expect("receiver plan");
    let settings = retry::Events::settings(32, plan.as_ref()).expect("native claims");
    let socket = Socket::bind(retry::BIND).expect("wire socket");
    socket.nonblock(true);
    let mut teardown = recovery::Teardown::new([route::Id::fixed::<0>()]);
    let mut events = Events(None);
    let mut driven = Ok(());
    ().run(
        settings,
        (),
        (),
        &mut teardown,
        |(), _, core| {
            let server = plan
                .bind(&mut events, core.driver())
                .expect("receiver endpoint");
            let remote = server.local_addr();
            driven = Session::run_for(core, server, TIMEOUT, |app| {
                'input: {
                    let bound: Bound<Span> = TIMEOUT.into();
                    let mut buffer = [0; 2048];
                    assert_eq!(
                        socket.send_to(&initial, remote).expect("Initial send"),
                        initial.len()
                    );
                    loop {
                        let mut turn = app.turn(bound)?;
                        if let Some((endpoint, _)) = turn.step() {
                            if matches!(&endpoint.handler().0, Some(Err(_))) {
                                break 'input;
                            }
                        }
                        match socket.recv_from(&mut buffer) {
                            Err(Error::Syscall(error)) if error.is_block() => {}
                            result => {
                                let (len, from) = result.expect("native TLS output");
                                assert_eq!(from, remote);
                                if let Some(wire) = peer
                                    .receive(&mut buffer[..len], &socket, remote, None)
                                    .expect("TLS flight")
                                {
                                    peer.open(wire).expect("native application protection");
                                }
                            }
                        }
                        if !peer.tls.is_handshaking() {
                            let _ = turn.finish()?;
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))?;
                    }
                    let finish = peer.finish(None).expect("Finished once");
                    assert_eq!(
                        socket.send_to(&finish, remote).expect("Finished send"),
                        finish.len()
                    );
                    let handle = loop {
                        let mut turn = app.turn(bound)?;
                        let ready = if let Some((endpoint, _)) = turn.step() {
                            if matches!(&endpoint.handler().0, Some(Err(_))) {
                                break 'input;
                            }
                            endpoint.sole().filter(|handle| {
                                endpoint
                                    .inspect(*handle)
                                    .is_some_and(|(_, _, view)| view.is_ready())
                            })
                        } else {
                            None
                        };
                        if let Some(handle) = ready {
                            let _ = turn.finish()?;
                            break handle;
                        }
                        turn.wait(bound, Duration::from_millis(10))?;
                    };
                    let input = peer.packet(bytes::HELD_FIN).expect("held FIN packet");
                    assert_eq!(
                        socket.send_to(&input, remote).expect("held FIN send"),
                        input.len()
                    );
                    let stream = Id::new(0).expect("peer Bidi0");
                    loop {
                        let mut turn = app.turn(bound)?;
                        if let Some((mut endpoint, step)) = turn.step() {
                            if matches!(&endpoint.handler().0, Some(Err(_))) {
                                break 'input;
                            }
                            let held = endpoint
                                .select_application(step.now(), handle)
                                .expect("live terminal owner")
                                .run(|terminal, mut conn| {
                                    let receive =
                                        conn.resolve_recv(stream).expect("receive direction");
                                    let (held, eof) = conn.hold_eof(receive);
                                    let Some(held) = held else { return false };
                                    assert!(eof);
                                    assert_eq!(held.as_ref(), b"held!");
                                    assert!(matches!(conn.hold_eof(receive), (None, true)));
                                    terminal.0.push(held.detach(&mut conn));
                                    assert!(terminal.1.is_empty());
                                    let send = conn.resolve_send(stream).expect("reply direction");
                                    conn.finish(send).expect("reply FIN");
                                    true
                                });
                            if held {
                                let _ = turn.finish()?;
                                break;
                            }
                        }
                        turn.wait(bound, Duration::from_millis(10))?;
                    }
                    loop {
                        let mut turn = app.turn(bound)?;
                        match socket.recv_from(&mut buffer) {
                            Err(Error::Syscall(error)) if error.is_block() => {}
                            result => {
                                let (len, from) = result.expect("native reply output");
                                assert_eq!(from, remote);
                                if let Some(wire) = peer
                                    .receive(&mut buffer[..len], &socket, remote, None)
                                    .expect("reply epochs")
                                {
                                    let packet = peer.open(wire).expect("authenticated reply");
                                    let largest = VarInt::try_from(packet.number().get())
                                        .expect("ACK packet number")
                                        .pack();
                                    let width = largest.as_ref().len();
                                    let mut ack = [0; 12];
                                    ack[0] = frame::TYPE_ACK;
                                    ack[1..1 + width].copy_from_slice(largest.as_ref());
                                    let ack =
                                        peer.packet(&ack[..width + 4]).expect("reply ACK packet");
                                    assert_eq!(
                                        socket.send_to(&ack, remote).expect("reply ACK send"),
                                        ack.len()
                                    );
                                }
                            }
                        }
                        if let Some((endpoint, _)) = turn.step() {
                            if matches!(&endpoint.handler().0, Some(Err(_))) {
                                break 'input;
                            }
                            let (_, terminal, view) =
                                endpoint.inspect(handle).expect("held connection");
                            assert_eq!(terminal.0.len(), 1);
                            assert_eq!(terminal.0[0].as_ref(), b"held!");
                            if view.is_send_complete(stream) == Ok(true) {
                                let _ = turn.finish()?;
                                break;
                            }
                        }
                        turn.wait(bound, Duration::from_millis(10))?;
                    }
                    let number = peer.next_packet_number();
                    let repeat = peer
                        .packet(bytes::HELD_FIN)
                        .expect("fresh packet with original FIN");
                    assert_eq!(
                        socket.send_to(&repeat, remote).expect("duplicate FIN send"),
                        repeat.len()
                    );
                    loop {
                        let mut turn = app.turn(bound)?;
                        if let Some((endpoint, _)) = turn.step() {
                            if matches!(&endpoint.handler().0, Some(Err(_))) {
                                break 'input;
                            }
                        }
                        let mut acked = None;
                        match socket.recv_from(&mut buffer) {
                            Err(Error::Syscall(error)) if error.is_block() => {}
                            result => {
                                let (len, from) = result.expect("native duplicate output");
                                assert_eq!(from, remote);
                                if let Some(wire) = peer
                                    .receive(&mut buffer[..len], &socket, remote, None)
                                    .expect("duplicate output epochs")
                                {
                                    let packet =
                                        peer.open(wire).expect("authenticated duplicate ACK");
                                    if let Some((&tag, tail)) = packet.body().split_first()
                                        && matches!(tag, frame::TYPE_ACK | frame::TYPE_ACK_ECN)
                                    {
                                        let mut cursor = Cursor::new(tail);
                                        let largest = cursor.varint().expect("ACK largest");
                                        cursor.skip().expect("ACK delay");
                                        let count = cursor.varint().expect("ACK range count");
                                        let first = cursor.varint().expect("ACK first range");
                                        cursor.ranges(count, largest, first).expect("ACK ranges");
                                        if tag == frame::TYPE_ACK_ECN {
                                            for _ in 0..3 {
                                                cursor.skip().expect("ACK ECN count");
                                            }
                                        }
                                        acked = Some(largest.get());
                                    }
                                }
                            }
                        }
                        if acked == Some(number) {
                            let _ = turn.finish()?;
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))?;
                    }
                    loop {
                        let mut turn = app.turn(bound)?;
                        if let Some((mut endpoint, step)) = turn.step() {
                            if matches!(&endpoint.handler().0, Some(Err(_))) {
                                break 'input;
                            }
                            endpoint
                                .select_application(step.now(), handle)
                                .expect("same terminal owner")
                                .run(|terminal, mut conn| {
                                    let receive =
                                        conn.resolve_recv(stream).expect("receive direction");
                                    assert!(matches!(conn.hold_eof(receive), (None, true)));
                                    assert_eq!(conn.view().is_send_complete(stream), Ok(true));
                                    assert_eq!(terminal.0.len(), 1);
                                    assert_eq!(terminal.0[0].as_ref(), b"held!");
                                    assert!(terminal.1.is_empty());
                                });
                            let _ = turn.finish()?;
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))?;
                    }
                    let reset = peer
                        .packet(bytes::HELD_BAD_RESET)
                        .expect("invalid final size packet");
                    assert_eq!(
                        socket.send_to(&reset, remote).expect("invalid RESET send"),
                        reset.len()
                    );
                    loop {
                        let mut turn = app.turn(bound)?;
                        if let Some((mut endpoint, step)) = turn.step() {
                            if matches!(&endpoint.handler().0, Some(Err(_))) {
                                break 'input;
                            }
                            let access =
                                endpoint.with_conn(step.now(), handle, |result| result.map(drop));
                            if access == Err(errors::Access::InvalidHandle) {
                                let _ = turn.finish()?;
                                break;
                            }
                            assert!(matches!(access, Ok(()) | Err(errors::Access::Closed)));
                        }
                        turn.wait(bound, Duration::from_millis(10))?;
                    }
                }
                Ok::<(), drive::Error>(())
            })
            .expect("native terminal session retirement");
        },
        |native| native.expect("native lifecycle"),
    );
    teardown
        .verify()
        .expect("native output and receive reclamation");
    match (events.0, driven) {
        (Some(Ok(())), Ok(())) => {}
        (None, result) => panic!("terminal callback not observed: {result:?}"),
        failure => panic!("terminal close and drive: {failure:?}"),
    }
}
