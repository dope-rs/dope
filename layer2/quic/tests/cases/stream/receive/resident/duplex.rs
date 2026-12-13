use crate::cases::stream::receive::resident;
use crate::common::{
    recovery, runtime,
    suite::owners::{Pair, readable},
};
use dope::core::executor::{drive::clock, session};
use dope::runtime::shutdown;
use dope_quic::{
    conn::{
        id,
        stream::{Error, event},
    },
    errors::Code,
    stream::send::{self, admit},
    wire::stream::Id,
};
use std::ops::ControlFlow;

pub(super) fn directions<'case: 'd, 'd>(
    app: &mut session::App<'_, '_, 'd, Pair<'case, 'd>, recovery::Teardown<2>, shutdown::Source>,
    client: id::Handle<id::Driver<'d>, 1>,
    bound: clock::Bound<clock::Span>,
    (request, reverse): (Id, Id),
) -> Result<Id, runtime::Error> {
    let mut inbound = b"request".as_slice();
    let mut outbound = b"frame-body".as_slice();
    Pair::until(app, client, bound, |mut conn, mut sender, _, _, _| {
        readable(&mut conn, request, &mut inbound);
        let received = conn
            .registry()
            .resolve_recv(request)
            .expect("request direction");
        let fin = conn.registry().is_recv_eof(received);
        let otherfin = {
            readable(&mut sender, reverse, &mut outbound);
            let received = sender
                .registry()
                .resolve_recv(reverse)
                .expect("reverse direction");
            sender.registry().is_recv_eof(received)
        };
        if !fin || !otherfin {
            return ControlFlow::Continue(());
        }
        assert!(inbound.is_empty());
        assert!(outbound.is_empty());
        let send = conn
            .registry()
            .resolve_send(request)
            .expect("live opposite half");
        conn.sender()
            .send(send, b"response")
            .expect("retired receive leaves send open");
        conn.sender().finish(send).expect("response FIN");
        ControlFlow::Break(())
    })?;
    let mut response = b"response".as_slice();
    let id = Pair::until(app, client, bound, |mut conn, mut sender, _, _, _| {
        let received = {
            readable(&mut sender, request, &mut response);
            let receive = sender
                .registry()
                .resolve_recv(request)
                .expect("response direction");
            sender.registry().is_recv_eof(receive) && sender.view().try_done(request) == Ok(true)
        };
        if !received
            || conn.view().try_done(request) != Ok(true)
            || conn.view().try_done(reverse) != Ok(true)
        {
            return ControlFlow::Continue(());
        }
        assert!(response.is_empty());
        let send = conn
            .registry()
            .resolve_send(request)
            .expect("retired peer Bidi");
        let late = (
            send::Buffer::Owned(vec![0x7e; 33]),
            None,
            send::Boundary::More,
        );
        assert!(matches!(
            conn.sender().try_submit(send, late),
            admit::Outcome::Discarded(admit::Cause::PeerRetired)
        ));
        assert_eq!(conn.view().send().charge().wire_bytes, 0);
        assert_eq!(conn.view().send().resident(), 0);
        while conn.receiver().poll_event().is_some() {}
        let stream = sender.sender().open_bidi().expect("unread stream");
        sender
            .sender()
            .send(stream.send(), b"partial")
            .expect("unread payload");
        ControlFlow::Break(stream.id())
    })?;
    Pair::until(app, client, bound, |conn, mut sender, _, _, _| {
        resident::writable(&mut sender);
        if !conn.view().has_events() {
            return ControlFlow::Continue(());
        }
        let stream = sender
            .registry()
            .resolve_send(id)
            .expect("unread send direction");
        sender
            .sender()
            .reset(stream, Code::from_u8(0x51), &mut ())
            .expect("reset unread payload");
        ControlFlow::Break(())
    })?;
    let (id, other) = Pair::until(app, client, bound, |mut conn, mut sender, _, _, _| {
        resident::writable(&mut sender);
        if sender.view().try_done(id) != Ok(true) {
            return ControlFlow::Continue(());
        }
        assert!(matches!(
            conn.receiver().poll_event(),
            Some(event::Item::Reset { id: actual, error_code: code })
                if actual.id() == id && code == Code::from_u8(0x51)
        ));
        assert!(
            conn.receiver().poll_event().is_none(),
            "RESET replaces the pending Readable"
        );
        let (id, other) = {
            let first = sender.sender().open_bidi().expect("stopped stream");
            let other = sender.sender().open_bidi().expect("unrelated stream");
            sender
                .sender()
                .stop(first.receive(), Code::from_u8(0x95))
                .expect("STOP before peer data");
            sender
                .sender()
                .send(other.send(), b"live")
                .expect("unrelated payload");
            assert_eq!(sender.view().try_open(first.id()), Ok(true));
            (first.id(), other.id())
        };
        assert_eq!(conn.view().try_open(id), Ok(false));
        assert_eq!(conn.view().try_done(id), Ok(false));
        ControlFlow::Break((id, other))
    })?;
    let mut live = Pair::until(app, client, bound, |mut conn, mut sender, _, _, _| {
        if conn.view().try_done(id) != Ok(true) {
            return ControlFlow::Continue(());
        }
        let mut stopped = 0;
        let mut live = b"live".as_slice();
        while let Some(event) = conn.receiver().poll_event() {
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
                    while let (Some(held), _) = conn.receiver().hold_eof(actual) {
                        live = live.strip_prefix(held.as_ref()).expect("live payload");
                        held.release(&mut conn);
                    }
                }
                _ => panic!("stopped peer event"),
            }
        }
        assert_eq!(stopped, 1);
        let send = conn
            .registry()
            .resolve_send(id)
            .expect("retired stopped direction");
        assert_eq!(
            conn.sender().send(send, b"late"),
            Err(Error::Discarded(admit::Cause::PeerRetired))
        );
        assert_eq!(conn.sender().send(send, &[]), Ok(()));
        conn.sender().finish(send).expect("retired finish is inert");
        conn.sender()
            .reset(send, Code::from_u8(0x95), &mut ())
            .expect("retired reset is inert");
        assert_eq!(conn.view().try_stopped(id), Ok(None));
        assert_eq!(conn.view().try_open(id), Ok(false));
        let recv = conn
            .registry()
            .resolve_recv(id)
            .expect("independent receive direction");
        assert!(!conn.registry().is_recv_eof(recv));
        while sender.receiver().poll_event().is_some() {}
        ControlFlow::Break(live)
    })?;
    let id = other;
    let id = Pair::until(app, client, bound, |mut conn, mut sender, _, _, _| {
        resident::writable(&mut sender);
        readable(&mut conn, id, &mut live);
        if !live.is_empty() {
            return ControlFlow::Continue(());
        }
        assert_eq!(conn.view().try_open(id), Ok(true));
        assert_eq!(conn.view().try_done(id), Ok(false));
        let stream = conn.sender().open_bidi().expect("unwanted stream");
        conn.sender()
            .send(stream.send(), b"unwanted")
            .expect("unwanted payload");
        ControlFlow::Break(stream.id())
    })?;
    Pair::until(app, client, bound, |_, mut sender, _, _, _| {
        while let Some(event) = sender.receiver().poll_event() {
            match event {
                event::Item::Writable => {}
                event::Item::Readable { id: actual } => {
                    assert_eq!(actual.id(), id);
                    sender
                        .sender()
                        .stop(actual, Code::from_u8(0x99))
                        .expect("STOP received payload");
                    return ControlFlow::Break(());
                }
                _ => panic!("unwanted stream event"),
            }
        }
        ControlFlow::Continue(())
    })?;
    let id = Pair::until(app, client, bound, |mut conn, mut sender, _, _, _| {
        if conn.view().try_done(id) != Ok(true) {
            return ControlFlow::Continue(());
        }
        assert!(matches!(
            conn.receiver().poll_event(),
            Some(event::Item::Stopped { id: actual, error_code: code })
                if actual.id() == id && code == Code::from_u8(0x99)
        ));
        assert!(conn.receiver().poll_event().is_none());
        assert!(matches!(
            sender.receiver().poll_event(),
            Some(event::Item::Reset { id: actual, error_code: code })
                if actual.id() == id && code == Code::from_u8(0x99)
        ));
        let receive = sender
            .registry()
            .resolve_recv(id)
            .expect("reset receive direction");
        assert!(sender.registry().is_recv_eof(receive));
        let stream = sender.sender().open_bidi().expect("stream before close");
        sender
            .sender()
            .send(stream.send(), b"held")
            .expect("outside held payload");
        ControlFlow::Break(stream.id())
    })?;
    Ok(id)
}
