use crate::stream::receive::resident::writable;
use crate::common::{recovery, runtime, suite::owners::Pair};
use dope::core::executor::{drive::clock, session};
use dope::runtime::shutdown;
use dope_quic::conn::{
    id,
    stream::{
        Error, event,
        recv::hold,
        resident::{self, Attach, Bind, Local, Owner, Release},
    },
};
use dope_quic::stream::send::{Buffer, admit::Outcome};
use std::ops::ControlFlow;

pub(super) fn reused<'case: 'd, 'd>(
    app: &mut session::App<'_, '_, 'd, Pair<'case, 'd>, recovery::Teardown<2>, shutdown::Source>,
    client: id::Handle<id::Driver<'d>, 1>,
    bound: clock::Bound<clock::Span>,
) -> Result<(), runtime::Error> {
    let id = Pair::until(app, client, bound, |_, mut sender, _, _, _| {
        writable(&mut sender);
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
        writable(&mut sender);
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
            writable(&mut sender);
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
                    let (buffer, credit) = held.into_parts();
                    let credit = credit.release_conn(&mut conn).detach(&mut conn);
                    let hold::ReleaseError::ForeignConnection(credit) = credit
                        .release(&mut sender)
                        .err()
                        .expect("foreign connection");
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
                    assert!(handle.try_slot(&conn) == Ok(Some(17)));
                    assert!(handle.try_release(&mut conn) == Ok(Release::Bound(17)));
                    assert!(conn.receiver().try_hold_eof(handle).is_err());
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
        writable(&mut sender);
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
            let owner = Owner::try_new(&conn, origin).expect("resident origin");
            assert!(owner.bind(&conn, retired).is_err());
            let local = Local::new(second, retired.key());
            let expected = owner.bind(&conn, local).err().expect("stale generation");
            let bytes = vec![7];
            let original = bytes.as_ptr();
            assert!(matches!(
                conn.sender().try_write_at(owner, local.id(), Some(local.key()), Buffer::Owned(bytes)),
                Outcome::Failed { owner: Buffer::Owned(bytes), error: resident::Error::Stale(stale) }
                    if bytes.as_ptr() == original && stale == expected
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
