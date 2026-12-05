use crate::cases::stream::receive::resident;
use crate::common::suite::drive::WAIT;
use crate::common::{recovery, runtime, suite::owners::Pair};
use dope::core::executor::{drive::clock, session};
use dope::runtime::shutdown;
use dope_quic::{
    conn::{
        Mutation, State, id,
        stream::{Error, event},
    },
    errors::{self, Code},
    runtime::mux::router,
    wire::stream::Id,
};
use std::{ops::ControlFlow, time::Duration};

pub(super) fn close<'case: 'd, 'd>(
    app: &mut session::App<'_, '_, 'd, Pair<'case, 'd>, recovery::Teardown<2>, shutdown::Source>,
    client: id::Handle<id::Driver<'d>, 1>,
    bound: clock::Bound<clock::Span>,
    id: Id,
) -> Result<(), runtime::Error> {
    let mut read = 0;
    Pair::until(
        app,
        client,
        bound,
        |mut conn, mut sender, terminal, _, _| {
            resident::writable(&mut sender);
            let stream = conn
                .registry()
                .resolve_recv(id)
                .expect("terminal receive direction");
            while let Some(event) = conn.receiver().poll_event() {
                match event {
                    event::Item::Readable { id: actual } => assert_eq!(actual.id(), id),
                    event::Item::Writable => {}
                    _ => panic!("terminal receive event"),
                }
            }
            loop {
                let (part, eof) = conn.receiver().hold_eof(stream);
                assert!(!eof);
                let Some(part) = part else { break };
                assert!(!part.as_ref().is_empty());
                read += part.as_ref().len();
                assert!(read <= 4);
                terminal.0.push(part.detach(&mut conn));
            }
            if read != 4 {
                return ControlFlow::Continue(());
            }
            let stream = sender
                .registry()
                .resolve_send(id)
                .expect("terminal send direction");
            sender
                .sender()
                .send(stream, b"credit")
                .expect("stream-only credit payload");
            ControlFlow::Break(())
        },
    )?;

    let mut read = 0;
    loop {
        let mut turn = app.turn(bound).map_err(runtime::Error::Drive)?;
        let Some((mut peers, step)) = turn.step() else {
            turn.wait(bound, Duration::from_millis(10))
                .map_err(runtime::Error::Drive)?;
            continue;
        };
        if matches!(&peers.server.handler().0, Some(Err(_))) {
            return Err(runtime::Error::TerminalClose);
        }
        let Some(other) = peers.server.sole() else {
            turn.wait(bound, Duration::from_millis(10))
                .map_err(runtime::Error::Drive)?;
            continue;
        };
        let now = step.now();
        let result = {
            let (_, root) = peers.client.split();
            peers.server.connections(now).run(other, |server| {
                let (terminal, mut conn) = server.expect("server retained state");
                router::Set::new(root, now.into_raw()).run(client, |client| {
                    let (_, mut sender) = client.expect("client connection");
                    resident::writable(&mut sender);
                    let stream = conn
                        .registry()
                        .resolve_recv(id)
                        .expect("terminal receive direction");
                    while let Some(event) = conn.receiver().poll_event() {
                        match event {
                            event::Item::Readable { id: actual } => assert_eq!(actual.id(), id),
                            event::Item::Writable => {}
                            _ => panic!("terminal receive event"),
                        }
                    }
                    loop {
                        let (part, eof) = conn.receiver().hold_eof(stream);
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
                        return ControlFlow::Continue(());
                    }
                    let stream = sender
                        .registry()
                        .resolve_send(id)
                        .expect("stream before close");
                    let due = now
                        .try_add(Duration::from_secs(1))
                        .expect("application deadline");
                    assert!(matches!(sender.set_deadline(Some(due)), Mutation::Replaced));
                    sender.set_ready(true);
                    sender.close(Code::from_u16(401), b"expired".to_vec());
                    assert_eq!(sender.view().output().lifecycle.state, State::Closing);
                    assert!(matches!(
                        sender.sender().open_bidi(),
                        Err(Error::NotEstablished)
                    ));
                    assert_eq!(
                        sender.sender().send(stream, b"late"),
                        Err(Error::NotEstablished)
                    );
                    let data = b"late".to_vec();
                    let storage = (data.as_ptr(), data.capacity());
                    assert!(matches!(
                        sender.packets().try_datagram(data),
                        Err(errors::SendFailure::Closed(data))
                            if (data.as_ptr(), data.capacity()) == storage && data == b"late"
                    ));
                    assert!(matches!(sender.set_deadline(None), Mutation::Unchanged));
                    sender.set_ready(true);
                    assert!(matches!(
                        sender.set_deadline(Some(due)),
                        Mutation::Unchanged
                    ));
                    ControlFlow::Break(())
                })
            })
        };
        if result.is_break() {
            assert_eq!(
                peers
                    .client
                    .connections(now)
                    .run(client, |result| result.map(drop)),
                Err(errors::Access::Closed),
            );
            let _ = turn.finish().map_err(runtime::Error::Drive)?;
            break;
        }
        turn.wait(bound, Duration::from_millis(10))
            .map_err(runtime::Error::Drive)?;
    }
    loop {
        let mut turn = app.turn(bound).map_err(runtime::Error::Drive)?;
        if let Some((mut peers, step)) = turn.step() {
            if matches!(&peers.server.handler().0, Some(Err(_))) {
                return Err(runtime::Error::TerminalClose);
            }
            let now = step.now();
            let other = peers.server.sole();
            let closed = peers
                .client
                .connections(now)
                .run(client, |result| result.map(drop));
            assert!(matches!(
                closed,
                Err(errors::Access::Closed | errors::Access::InvalidHandle)
            ));
            if let Some(other) = other {
                let server = peers
                    .server
                    .connections(now)
                    .run(other, |result| result.map(drop));
                assert!(matches!(
                    server,
                    Ok(()) | Err(errors::Access::Closed | errors::Access::InvalidHandle)
                ));
            }
            if closed == Err(errors::Access::InvalidHandle)
                && other.is_none()
                && matches!(&peers.server.handler().0, Some(Ok(())))
            {
                turn.finish().map_err(runtime::Error::Drive)?;
                break;
            }
        }
        turn.wait(bound, WAIT).map_err(runtime::Error::Drive)?;
    }
    Ok(())
}
