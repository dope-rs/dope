use crate::common::{peer::Config, runtime::gso};
use dope_quic::conn::life::options::{self, Options};
use dope_quic::{conn::stream::Event, errors::Code};
use std::time::Duration;

#[test]
fn traverses_after_removal() {
    let mut srv_opts: options::Config = Config::new(32, 1 << 20, 0, 128)
        .try_build()
        .expect("server transport")
        .into();
    srv_opts.streams.local_bidi = 0;
    srv_opts.streams.local_uni = 128;
    let srv_opts = Options::try_from(srv_opts).expect("server stream capacity");
    let mut cli_opts: options::Config = Config::new(32, 1 << 20, 0, 128)
        .try_build()
        .expect("client transport")
        .into();
    cli_opts.streams.local_bidi = 0;
    cli_opts.streams.local_uni = 128;
    let cli_opts = Options::try_from(cli_opts).expect("client stream capacity");
    gso::Pair::try_run(
        srv_opts,
        cli_opts,
        Duration::from_secs(5),
        |app, server, client, bound| {
            let ids = loop {
                let mut turn = app.turn(bound).expect("stream publication turn");
                if let Some((mut peers, step)) = turn.step() {
                    let peers = peers.client.connections(step.now()).run(client, |conn| {
                        let (_, mut conn) = conn.expect("client access");
                        let mut peers = Vec::with_capacity(128);
                        for index in 0..128_u8 {
                            let id = conn.sender().open_uni().expect("configured unidirectional stream");
                            conn.sender().send(id, &[index; 64]).expect("stream input");
                            if index % 3 == 0 {
                                conn.sender().reset(id, Code::from_u8(7), &mut ()).expect("remove stream");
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
                if let Some((mut peers, step)) = turn.step() {
                    {
                        let mut view = peers.server.view();
                        let events = view.as_mut().get_mut();
                        for (handle, event) in events.streams.drain(..) {
                            if handle == server
                                && let Event::Reset {
                                    id,
                                    error_code: code,
                                } = event
                            {
                                assert_eq!(code, Code::from_u8(7));
                                assert!(!resets.contains(&id));
                                resets.push(id);
                            }
                        }
                    }
                    peers.server.connections(step.now()).run(server, |conn| {
                        let (_, mut conn) = conn.expect("server access");
                        for (index, id) in ids.iter().enumerate() {
                            if index % 3 == 0 {
                                continue;
                            }
                            let recv = conn.registry().resolve_recv(*id).expect("paired receive direction");
                            if let Some(held) = conn.receiver().hold(recv) {
                                received[index].extend(held.release(&mut conn));
                            }
                        }
                    });
                    let (_, _, sender) = peers.client.inspect(client).expect("client");
                    if resets.len() == 43
                        && received
                            .iter()
                            .enumerate()
                            .all(|(index, bytes)| index % 3 == 0 || bytes.len() == 64)
                        && sender.send().charge().wire_bytes == 0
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
