use crate::cases::stream::receive::resident;
use crate::common::{recovery, runtime, suite::owners::Pair};
use dope::core::executor::{drive::clock, session};
use dope::runtime::shutdown;
use dope_quic::conn::{
    id,
    stream::{
        Error, event,
        recv::hold,
        resident::{Attach, Bind, Bound, Fault, Owner},
    },
};
use std::ops::ControlFlow;

pub(super) fn reused<'case: 'd, 'd>(
    app: &mut session::App<'_, '_, 'd, Pair<'case, 'd>, recovery::Teardown<2>, shutdown::Source>,
    client: id::Handle<id::Driver<'d>, 1>,
    bound: clock::Bound<clock::Span>,
) -> Result<(), runtime::Error> {
    let id = Pair::until(app, client, bound, |_, mut sender, _, _, _| {
        resident::writable(&mut sender);
        if sender.view().output().lifecycle.state.is_ready() {
            let stream = sender.sender().open_uni().expect("empty stream");
            assert!(matches!(
                sender.view().try_eof(stream.id()),
                Err(Error::InvalidDirection)
            ));
            assert!(matches!(
                sender.registry().resolve_recv(stream.id()),
                Err(Error::InvalidDirection)
            ));
            sender.sender().finish(stream).expect("empty FIN");
            return ControlFlow::Break(stream.id());
        }
        ControlFlow::Continue(())
    })?;
    let first = Pair::until(app, client, bound, |mut conn, mut sender, _, _, _| {
        resident::writable(&mut sender);
        assert!(matches!(
            conn.view().try_open(id),
            Err(Error::InvalidDirection)
        ));
        assert!(matches!(
            conn.registry().resolve_send(id),
            Err(Error::InvalidDirection)
        ));
        let Some(handle) = conn.registry().handle(id) else {
            return ControlFlow::Continue(());
        };
        assert!(handle.try_attach(&mut conn) == Ok(Attach::Added));
        let (held, eof) = conn
            .receiver()
            .try_hold_eof(handle)
            .expect("admitted resident");
        assert!(held.is_none() && eof);
        while let Some(event) = conn.receiver().poll_event() {
            assert!(
                matches!(event, event::Item::Writable),
                "consumed FIN is not readable"
            );
        }
        assert!(handle.try_release(&mut conn).is_ok());
        let stream = sender.sender().open_uni().expect("first stream");
        sender
            .sender()
            .send(stream, b"first")
            .expect("first payload");
        sender.sender().finish(stream).expect("first FIN");
        ControlFlow::Break(stream.id())
    })?;
    let mut read = 0;
    let mut binding = None;
    let (second, origin, retired) =
        Pair::until(app, client, bound, |mut conn, mut sender, _, _, _| {
            resident::writable(&mut sender);
            let stream = loop {
                match conn.receiver().poll_event() {
                    Some(event::Item::Writable) => {}
                    None => return ControlFlow::Continue(()),
                    event => {
                        assert!(matches!(event, Some(event::Item::Readable { .. })));
                        if let Some(event::Item::Readable { id }) = event {
                            break id;
                        }
                    }
                }
            };
            assert_eq!(stream.id(), first);
            let handle = match binding {
                Some((origin, local)) => {
                    let owner = Owner::try_new(&conn, origin).expect("resident origin");
                    owner.bind(&conn, local).expect("same resident generation")
                }
                None => {
                    let handle = conn
                        .registry()
                        .handle(first)
                        .expect("first resident handle");
                    assert!(handle.try_attach(&mut conn) == Ok(Attach::Added));
                    assert!(handle.try_bind(&mut conn, 17) == Ok(Bind::Added));
                    binding = Some((conn.registry().origin(), handle.local()));
                    handle
                }
            };
            if read == 0 {
                assert!(!conn.registry().is_recv_eof(stream));
            }
            loop {
                let (held, eof) = conn
                    .receiver()
                    .try_hold_eof(handle)
                    .expect("resident stream");
                if let Some(held) = held {
                    let bytes = held.as_ref();
                    assert!(!bytes.is_empty(), "positive receive payload");
                    let len = bytes.len();
                    let end = read + len;
                    assert_eq!(b"first".get(read..end), Some(bytes));
                    read = end;
                    if eof {
                        assert!(matches!(
                            conn.receiver().try_hold_eof(handle),
                            Ok((None, true))
                        ));
                    }
                    let held = held.detach(&mut conn);
                    let held = {
                        let error = held
                            .release(&mut sender)
                            .expect_err("foreign connection preserves the receipt");
                        assert_eq!(error.kind(), hold::ErrorKind::ForeignConnection);
                        error.into_inner()
                    };
                    assert_eq!(held.as_ref(), &b"first"[read - len..read]);
                    let (buffer, credit) = held.into_parts();
                    let credit = credit
                        .release_conn(&mut conn)
                        .map_err(|error| error.kind())
                        .expect("same connection returns connection credit");
                    let credit = {
                        let error = credit
                            .release(&mut sender)
                            .expect_err("foreign connection preserves stream credit");
                        assert_eq!(error.kind(), hold::ErrorKind::ForeignConnection);
                        error.into_inner()
                    };
                    assert_eq!(credit.len(), len);
                    credit
                        .release(&mut conn)
                        .map_err(|error| error.kind())
                        .expect("same connection returns stream credit");
                    assert_eq!(buffer.as_slice(), &b"first"[read - len..read]);
                } else if !eof {
                    return ControlFlow::Continue(());
                }
                if eof {
                    assert_eq!(read, b"first".len());
                    assert!(conn.registry().is_recv_eof(stream));
                    assert!(matches!(
                        conn.receiver().try_hold_eof(handle),
                        Ok((None, true))
                    ));
                    let (origin, local) = binding.expect("attached resident");
                    assert!(
                        Bound::try_new(&mut conn, handle, 18).err()
                            == Some(Fault::Bound {
                                local,
                                expected: 18,
                                actual: 17,
                            })
                    );
                    assert!(handle.try_slot(&conn) == Ok(Some(17)));
                    Bound::try_new(&mut conn, handle, 17)
                        .expect("binding")
                        .retire();
                    assert!(matches!(
                        conn.receiver().try_hold_eof(handle),
                        Err(stale) if stale.local() == local && stale.actual().is_none()
                    ));
                    let stream = sender.sender().open_uni().expect("second stream");
                    sender
                        .sender()
                        .send(stream, b"second")
                        .expect("second payload");
                    return ControlFlow::Break((stream.id(), origin, local));
                }
            }
        })?;
    let mut read = 0;
    Pair::until(app, client, bound, |mut conn, mut sender, _, _, _| {
        resident::writable(&mut sender);
        let stream = loop {
            match conn.receiver().poll_event() {
                Some(event::Item::Writable) => {}
                None => return ControlFlow::Continue(()),
                event => {
                    assert!(matches!(event, Some(event::Item::Readable { .. })));
                    if let Some(event::Item::Readable { id }) = event {
                        break id;
                    }
                }
            }
        };
        assert_eq!(stream.id(), second);
        let handle = conn
            .registry()
            .handle(second)
            .expect("second resident handle");
        if read == 0 {
            let reused = handle.local().key();
            assert_eq!(reused.raw().get() as u32, retired.key().raw().get() as u32);
            assert_ne!(reused.raw().get() >> 32, retired.key().raw().get() >> 32);
            let owner = Owner::try_new(&conn, origin).expect("resident origin");
            assert!(matches!(
                owner.bind(&conn, retired),
                Err(stale) if stale.local() == retired && stale.actual().is_none()
            ));
            assert!(handle.try_slot(&conn) == Ok(None));
        }
        loop {
            let (held, eof) = conn.receiver().hold_eof(stream);
            assert!(!eof);
            let Some(held) = held else {
                return ControlFlow::Continue(());
            };
            let bytes = held.as_ref();
            assert!(!bytes.is_empty(), "positive receive payload");
            let end = read + bytes.len();
            assert_eq!(b"second".get(read..end), Some(bytes));
            read = end;
            if read == b"second".len() {
                assert!(matches!(
                    conn.receiver().try_hold_eof(handle),
                    Ok((None, false))
                ));
            }
            held.release(&mut conn);
            if read == b"second".len() {
                return ControlFlow::Break(());
            }
        }
    })?;
    Ok(())
}
