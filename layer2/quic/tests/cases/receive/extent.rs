use crate::assert_live;
use crate::common::{runtime::relay, suite::peers::packet::bytes};
use dope_quic::{
    conn::{
        Error,
        life::options::{self, Options},
    },
    errors,
    proto::param,
    runtime::receive,
};
use std::time::Duration;

#[test]
fn uses_consumed_extent() {
    for maximum in [4, 3] {
        let params = param::Set::builder()
            .datagram(Some(maximum))
            .try_build()
            .expect("datagram limit");
        let mut draft: options::Config = Default::default();
        draft.path.params = params;
        draft.streams.local_uni = 3;
        draft.streams.receive_segments = 1;
        relay::Events::try_run::<receive::Copied>(
            Options::try_from(draft).expect("original receive limits"),
            Duration::from_secs(5),
            |app, peer, socket, remote, handle, _, bound| {
                let packet = peer.packet(bytes::DATAGRAM_WIDE).expect("datagram packet");
                relay::send(socket, remote, None, &packet).expect("wide length datagram send");
                loop {
                    let mut turn = app.turn(bound).expect("extent receive turn");
                    if let Some((mut endpoint, step)) = turn.step() {
                        if maximum == 4 {
                            assert!(endpoint.handler().received.is_empty());
                            assert!(endpoint.handler().diagnostics.is_none());
                            let read = assert_live(
                                endpoint.connections(step.now()),
                                handle,
                                |mut conn| {
                                    let Some(bytes) = conn.packets().pop_datagram() else {
                                        return false;
                                    };
                                    assert_eq!(bytes, bytes::DATAGRAM_PAYLOAD);
                                    assert!(conn.packets().pop_datagram().is_none());
                                    true
                                },
                            );
                            if read {
                                let _ = turn.finish().expect("finish admitted extent");
                                break;
                            }
                        } else if let Some(error) = endpoint.view().get_mut().received.pop() {
                            assert!(matches!(
                                error,
                                errors::Receive::Packet(Error::ProtocolViolation)
                            ));
                            assert!(endpoint.handler().received.is_empty());
                            let received = endpoint.connections(step.now()).run(handle, |conn| {
                                conn.map(|(_, mut conn)| conn.packets().pop_datagram())
                            });
                            assert!(matches!(
                                received,
                                Err(errors::Access::Closed | errors::Access::InvalidHandle)
                            ));
                            let _ = turn.finish().expect("finish rejected extent");
                            break;
                        }
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("extent receive wait");
                }
            },
        )
        .expect("consumed datagram extent");
    }
}
