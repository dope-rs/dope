pub mod common;

use common::{peer::Config, runtime::gso};
use dope_quic::{conn::stream::Event, errors::Code};
use std::time::Duration;

#[test]
fn traverses_after_removal() {
    let server_options = Config::new(32, 1 << 20, 0, 128)
        .try_build()
        .expect("server transport")
        .into_builder()
        .local_bidi(0)
        .local_uni(128)
        .try_build()
        .expect("server stream capacity");
    let client_options = Config::new(32, 1 << 20, 0, 128)
        .try_build()
        .expect("client transport")
        .into_builder()
        .local_bidi(0)
        .local_uni(128)
        .try_build()
        .expect("client stream capacity");
    gso::run(
        server_options,
        client_options,
        Duration::from_secs(5),
        |app, server, client, bound| {
            let peers = loop {
                let mut turn = app.turn(bound).expect("stream publication turn");
                if let Some((mut endpoints, step)) = turn.step() {
                    let peers = endpoints
                        .client
                        .with_conn(step.now(), client, |connection| {
                            let mut conn = connection.expect("client access");
                            let mut peers = Vec::with_capacity(128);
                            for index in 0..128_u8 {
                                let id = conn.open_uni().expect("configured unidirectional stream");
                                conn.send(id, &[index; 64]).expect("stream input");
                                if index % 3 == 0 {
                                    conn.reset(id, Code::from_u8(7)).expect("remove stream");
                                }
                                peers.push(id.id());
                            }
                            peers
                        });
                    let _ = turn.finish().expect("finish stream publication");
                    break peers;
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("stream publication wait");
            };
            let mut received = vec![Vec::new(); 128];
            let mut resets = Vec::new();
            loop {
                let mut turn = app.turn(bound).expect("stream credit turn");
                if let Some((mut endpoints, step)) = turn.step() {
                    {
                        let mut view = endpoints.server.view();
                        let events = view.as_mut().get_mut();
                        for (handle, event) in events.streams.drain(..) {
                            if handle == server
                                && let Event::Reset { id, error_code } = event
                            {
                                assert_eq!(error_code, Code::from_u8(7));
                                assert!(!resets.contains(&id));
                                resets.push(id);
                            }
                        }
                    }
                    endpoints
                        .server
                        .with_conn(step.now(), server, |connection| {
                            let mut conn = connection.expect("server access");
                            for (index, id) in peers.iter().enumerate() {
                                if index % 3 == 0 {
                                    continue;
                                }
                                let recv =
                                    conn.resolve_recv(*id).expect("paired receive direction");
                                if let Some(held) = conn.hold(recv) {
                                    received[index].extend(held.release(&mut conn));
                                }
                            }
                        });
                    let (_, _, sender) = endpoints.client.inspect(client).expect("client");
                    if resets.len() == 43
                        && received
                            .iter()
                            .enumerate()
                            .all(|(index, bytes)| index % 3 == 0 || bytes.len() == 64)
                        && sender.stream_wire_bytes() == 0
                    {
                        let _ = turn.finish().expect("finish stream credit");
                        break;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("stream credit wait");
            }
            assert_eq!(resets.len(), 43);
            for (index, bytes) in received.iter().enumerate() {
                if index % 3 != 0 {
                    assert_eq!(bytes.as_slice(), &[index as u8; 64]);
                }
            }
        },
    )
    .expect("native application");
}
