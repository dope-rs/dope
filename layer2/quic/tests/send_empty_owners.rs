pub mod common;

use common::{peer::Scope as _, suite::peers::config::try_budget};
use dope_quic::{
    conn::stream::SendOutcome,
    errors::Code,
    stream::{
        release,
        send::{self, admit},
    },
};
use o3::buffer::storage;

#[test]
fn empty_owners() {
    let mut pair = try_budget(64, 64, 2).expect("send budgets");
    let client = &mut pair.client;
    let stream = client.send_streams().open_bidi().expect("local stream");
    assert!(matches!(
        client
            .send_streams()
            .try_send(stream, send::Buffer::Owned(Vec::with_capacity(64))),
        SendOutcome::Accepted
    ));
    assert_eq!(client.stream_state().resident(), 0);

    client.with_scope(|mut scope| {
        let mut streams = scope.streams();
        let stream = streams
            .view()
            .resolve_send(stream.id())
            .expect("send access");
        let parts = (
            send::Buffer::Retained(
                o3::buffer::resident::Shared::from(storage::Shared::new()).into(),
            ),
            Some(send::Buffer::Retained(
                o3::buffer::resident::Shared::from(storage::Shared::new()).into(),
            )),
            send::Boundary::More,
        );
        let admitted = match streams.send().try_admit(stream, parts) {
            admit::Outcome::Admitted(admitted) => Some(admitted),
            _ => None,
        }
        .expect("empty owner batch admitted");
        assert!(admitted.get().2 == send::Boundary::More);
        admitted.commit();
        let mut released = None;
        streams
            .send()
            .reset_with(stream, Code::ZERO, &mut |event| released = Some(event))
            .expect("empty stream reset");
        let released = released.expect("reset emits terminal evidence");
        assert!(released.source.id() == stream.id());
        assert!(matches!(released.cause, release::Cause::Reset));
        assert!(released.charge.is_empty());
    });
    let next = client.send_streams().open_bidi().expect("next stream");
    client.with_scope(|mut scope| {
        let mut streams = scope.streams();
        let id = streams.view().resolve_send(next.id()).expect("send access");
        let parts = (
            send::Buffer::Owned(vec![1; 32]),
            Some(send::Buffer::Owned(vec![2; 32])),
            send::Boundary::More,
        );
        let admitted = match streams.send().try_admit(id, parts) {
            admit::Outcome::Admitted(admitted) => Some(admitted),
            _ => None,
        }
        .expect("both physical nodes reserved");
        drop(admitted);
    });
    assert_eq!(client.stream_state().wire_bytes(), 0);
    assert_eq!(client.stream_state().segments(), 0);
    let parts = (
        send::Buffer::Owned(vec![1; 32]),
        Some(send::Buffer::Owned(vec![2; 32])),
        send::Boundary::More,
    );
    assert!(matches!(
        client.send_streams().try_send(next, parts),
        SendOutcome::Accepted
    ));
    assert_eq!(client.stream_state().active_bytes(), 64);
}
