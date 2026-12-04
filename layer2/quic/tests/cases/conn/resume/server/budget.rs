use crate::common::{
    peer::udp, recovery::Teardown, runtime::relay::Events, suite::peers::packet::Session,
};
use dope::{
    core::executor::{
        drive::clock::{Bound, Span},
        session::App,
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::{Epoch, State, life::status::phase::Close, output::Egress},
    errors::{Access, Code},
    runtime::endpoint::{Endpoint, Idle, owner::Pooled},
    stream::RecvBuffer,
    wire::{packet::short::Protected, stream::Id},
};
use dope_test::harness::{peer::udp::Socket, scenario::TIMEOUT};
use o3::mem::Rejected;
use std::{net::SocketAddr, time::Duration};

fn observed(output: &Egress, credited: u64) -> u64 {
    assert!(!output.activity.peer_address_validated);
    let received = output.activity.amplification_received;
    assert!(received <= credited);
    received
}

pub(super) fn exhaust<'d>(
    app: &mut App<
        '_,
        '_,
        'd,
        Endpoint<'d, 0, &mut Events<'d>, RecvBuffer<'d>, Idle, Pooled<'_>>,
        Teardown<1>,
        shutdown::Source,
    >,
    socket: &Socket<'_>,
    remote: SocketAddr,
    initial: &[u8],
    input: &mut [u8],
    mut rxbytes: u64,
    close: Option<&Session>,
    bound: Bound<Span>,
) {
    let mut raw = [0; 1200];
    let mut sent = 0u64;
    let mut blocked = None;
    let mut probes = 0;
    let handle = loop {
        while let Some(wire) = udp::recv(socket, remote, input).expect("receive datagram") {
            sent += wire.len() as u64;
        }
        let mut turn = app.turn(bound).expect("amplification turn");
        if let Some((endpoint, step)) = turn.step() {
            super::healthy(endpoint.handler());
            if let Some(&handle) = endpoint.handler().created.first() {
                assert_eq!(endpoint.len(), 1);
                let view = endpoint.inspect(handle).expect("same unvalidated owner").2;
                let output = view.output();
                assert!(!output.lifecycle.state.is_ready());
                let received = observed(output, rxbytes);
                let left = (3 * received)
                    .checked_sub(sent)
                    .expect("native amplification bound");
                let now = step.now();
                if received == rxbytes
                    && left < raw.len() as u64
                    && view.next_timer().is_none()
                    && endpoint
                        .deadline(now)
                        .is_none_or(|due| due > now.into_raw())
                {
                    let journal = &output.recovery.packet_journals;
                    let long = journal.count(Epoch::Initial) + journal.count(Epoch::Handshake);
                    if let Some((prior, count, bytes)) = blocked {
                        assert_eq!(handle, prior);
                        if long > count && sent > bytes {
                            probes += 1;
                            if probes == 2 {
                                let _ = turn.finish().expect("settle blocked PTO");
                                break handle;
                            }
                            blocked = Some((handle, long, sent));
                        }
                    } else {
                        let (_, cid) = view
                            .path()
                            .local
                            .cids()
                            .next()
                            .expect("routable server CID");
                        raw[1..9].copy_from_slice(cid);
                        blocked = Some((handle, long, sent));
                    }
                    let needed = (raw.len()
                        - usize::try_from(left).expect("remaining wire credit"))
                    .div_ceil(3)
                    .max(9);
                    udp::send(socket, remote, &raw[..needed]).expect("grant PTO credit");
                    rxbytes += needed as u64;
                }
            }
        }
        turn.wait(bound, Duration::from_millis(10))
            .expect("amplification wait");
    };
    let left = (3 * rxbytes)
        .checked_sub(sent)
        .expect("remaining native credit");
    assert!(left < 29);
    if left == 0 {
        udp::send(socket, remote, &raw[..9]).expect("send datagram");
        rxbytes += 9;
    }
    let appwire = loop {
        let mut turn = app.turn(bound).expect("early credit turn");
        if let Some((mut endpoint, step)) = turn.step() {
            let now = step.now();
            super::healthy(endpoint.handler());
            let (_, _, view) = endpoint.inspect(handle).expect("same blocked owner");
            assert!(!view.output().lifecycle.state.is_ready());
            let credited = observed(view.output(), rxbytes);
            if credited == rxbytes {
                assert!((1..29).contains(&(3 * credited - sent)));
                assert_eq!(view.next_timer(), None);
                let appwire = view
                    .output()
                    .recovery
                    .packet_journals
                    .count(Epoch::Application);
                endpoint.connections(now).run(handle, |link| {
                    let (_, mut conn) = link.expect("early receive owner");
                    if close.is_some() {
                        conn.close(Code::ZERO, Vec::new());
                        let life = &conn.view().output().lifecycle;
                        assert_eq!(life.state, State::Closing);
                        assert!(matches!(
                            &life.pending_close,
                            Some(Close::LocalApplication { error_code, reason })
                                if *error_code == Code::ZERO && reason.is_empty()
                        ));
                    } else {
                        let id = conn
                            .registry().resolve_recv(Id::new(0).expect("early bidirectional stream"))
                            .expect("incoming stream direction");
                        let mut bytes = Vec::new();
                        assert_eq!(conn.receiver().recv(id, &mut bytes), Ok(4));
                        assert_eq!(bytes, b"lane");
                    }
                });
                let _ = turn.finish().expect("finish early credit return");
                break appwire;
            }
        }
        turn.wait(bound, Duration::from_millis(10))
            .expect("positive credit wait");
    };
    if let Some(peer) = close {
        let (deadline, bound) = loop {
            assert!(
                udp::recv(socket, remote, input)
                    .expect("blocked close socket")
                    .is_none()
            );
            let mut turn = app.turn(bound).expect("blocked close turn");
            if let Some((mut endpoint, step)) = turn.step() {
                let now = step.now();
                super::healthy(endpoint.handler());
                assert_eq!(endpoint.sole(), Some(handle));
                if endpoint.inspect(handle).is_none()
                    && let Some(deadline) = endpoint.deadline(now)
                    && deadline > now.into_raw()
                {
                    assert_eq!(
                        endpoint.connections(now).try_close(handle),
                        Err(Access::Closed)
                    );
                    let bound: Bound<Span> = deadline
                        .duration_since(now.into_raw())
                        .checked_add(TIMEOUT)
                        .expect("terminal wait budget")
                        .into();
                    let _ = turn.finish().expect("finish blocked close turn");
                    break (deadline, bound);
                }
            }
            turn.wait(bound, Duration::from_millis(10))
                .expect("blocked close wait");
        };
        udp::send(socket, remote, &raw).expect("send datagram");
        rxbytes += raw.len() as u64;
        let mut closed = 0u64;
        loop {
            if let Some(wire) = udp::recv(socket, remote, input).expect("receive datagram") {
                assert_eq!(closed, 0);
                Protected::parse(&mut *wire, peer.local.length())
                    .map_err(Rejected::discard)
                    .expect("protected terminal packet");
                assert!(wire[1..].starts_with(peer.local.as_slice()));
                closed = wire.len() as u64;
                sent += closed;
            }
            let mut turn = app.turn(bound).expect("close publication turn");
            if let Some((endpoint, step)) = turn.step() {
                super::healthy(endpoint.handler());
                assert_eq!(endpoint.sole(), Some(handle));
                if closed != 0 && endpoint.deadline(step.now()) == Some(deadline) {
                    assert!(sent <= 3 * rxbytes);
                    let _ = turn.finish().expect("finish protected close");
                    break;
                }
            }
            turn.wait(bound, Duration::from_millis(10))
                .expect("close publication wait");
        }
        loop {
            assert!(
                udp::recv(socket, remote, input)
                    .expect("receive datagram")
                    .is_none(),
                "repeated close"
            );
            let mut turn = app.turn(bound).expect("closing expiry turn");
            if let Some((mut endpoint, step)) = turn.step() {
                super::healthy(endpoint.handler());
                let now = step.now();
                if endpoint.is_empty() {
                    assert!(now.into_raw() >= deadline);
                    assert_eq!(
                        endpoint.connections(now).try_close(handle),
                        Err(Access::InvalidHandle)
                    );
                    let _ = turn.finish().expect("finish native close expiry");
                    break;
                }
                assert_eq!(endpoint.sole(), Some(handle));
                if now.into_raw() < deadline {
                    assert_eq!(endpoint.deadline(now), Some(deadline));
                }
            }
            turn.wait(bound, Duration::from_millis(10))
                .expect("closing expiry wait");
        }
        return;
    }
    loop {
        let mut turn = app.turn(bound).expect("blocked control turn");
        if let Some((endpoint, step)) = turn.step() {
            let now = step.now();
            super::healthy(endpoint.handler());
            let (_, _, view) = endpoint
                .inspect(handle)
                .expect("same pending flow-control owner");
            assert_eq!(observed(view.output(), rxbytes), rxbytes);
            assert!(!view.output().lifecycle.state.is_ready());
            assert_eq!(view.next_timer(), None);
            assert_eq!(
                view.output()
                    .recovery
                    .packet_journals
                    .count(Epoch::Application),
                appwire
            );
            if endpoint
                .deadline(now)
                .is_none_or(|due| due > now.into_raw())
            {
                let _ = turn.finish().expect("finish idle native control turn");
                break;
            }
        }
        turn.wait(bound, Duration::from_millis(10))
            .expect("blocked control wait");
    }
    udp::send(socket, remote, &raw).expect("send datagram");
    rxbytes += raw.len() as u64;
    let mut control = 0u64;
    loop {
        if let Some(wire) = udp::recv(socket, remote, input).expect("receive datagram") {
            assert!(wire.len() >= 29);
            sent += wire.len() as u64;
            if wire[0] & 0xc0 == 0x40 {
                control += wire.len() as u64;
                assert!(control < raw.len() as u64);
            }
        }
        let mut turn = app.turn(bound).expect("flow-control publication turn");
        if let Some((endpoint, _)) = turn.step() {
            super::healthy(endpoint.handler());
            let (_, _, view) = endpoint
                .inspect(handle)
                .expect("same protected credit owner");
            assert!(!view.output().lifecycle.state.is_ready());
            if observed(view.output(), rxbytes) == rxbytes
                && control != 0
                && view
                    .output()
                    .recovery
                    .packet_journals
                    .count(Epoch::Application)
                    > appwire
            {
                assert!(sent <= 3 * rxbytes);
                let _ = turn.finish().expect("finish protected credit publication");
                break;
            }
        }
        turn.wait(bound, Duration::from_millis(10))
            .expect("flow-control publication wait");
    }
    udp::send(socket, remote, initial).expect("send datagram");
    rxbytes += initial.len() as u64;
    loop {
        let mut turn = app.turn(bound).expect("Initial replay accounting turn");
        if let Some((endpoint, _)) = turn.step() {
            super::healthy(endpoint.handler());
            let (_, _, view) = endpoint
                .inspect(handle)
                .expect("same replayed Initial owner");
            if observed(view.output(), rxbytes) == rxbytes {
                let _ = turn.finish().expect("finish Initial replay accounting");
                break;
            }
        }
        turn.wait(bound, Duration::from_millis(10))
            .expect("Initial replay accounting wait");
    }
}
