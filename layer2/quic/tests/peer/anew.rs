use crate::common::{tls, wire};
use dope_quic::stream;
use dope_tls::rustls;
use std::sync;

/// a handshake without packets, with a server that issues tickets
fn shake(
    client: &sync::Arc<rustls::ClientConfig>,
    server: &sync::Arc<rustls::ServerConfig>,
) -> Option<rustls::HandshakeKind> {
    use crate::common::{rfc::Params, tls::host};
    use dope_tls::rustls::quic::{ClientConnection, Connection, ServerConnection, Version};
    let said = Params::NONE.write();
    let client = ClientConnection::new(client.clone(), Version::V1, host(), said.clone());
    let server = ServerConnection::new(server.clone(), Version::V1, said);
    let mut client = Connection::from(client.expect("client"));
    let mut server = Connection::from(server.expect("server"));
    for _ in 0..3 {
        for (one, other) in [(true, false), (false, true)] {
            use dope_tls::rustls::quic::Space;
            let mut space = Space::Initial;
            loop {
                use dope_tls::rustls::quic::KeyChange;
                let mut bytes = Vec::new();
                let from = if one { &mut client } else { &mut server };
                let change = from.write_hs(&mut bytes);
                let to = if other { &mut client } else { &mut server };
                if !bytes.is_empty() {
                    to.read_hs_in_space(&bytes, space).expect("handshake");
                }
                space = match change {
                    Some(KeyChange::Handshake { .. }) => Space::Handshake,
                    Some(KeyChange::OneRtt { .. }) => Space::ApplicationData,
                    None => break,
                };
            }
        }
    }
    client.handshake_kind()
}

fn whole(net: &mut wire::Wire<'_, '_, '_>, client: &sync::Arc<rustls::ClientConfig>, number: u64) {
    use crate::common::{
        end::End,
        far::{frames, guest, params, part},
        rfc::Frame,
    };
    use std::slice::from_ref;
    let mut peer = guest(params(), number);
    peer.end = End::dial(client, params(), number);
    peer.meet::<3>(net);
    peer.ack(net);
    let ask = part(0, 0, b"again", true);
    peer.send(net, from_ref(&ask));
    net.after(25);
    peer.pass(net);
    assert!(frames(&peer).any(|frame| frame == ask));
    let ticket = |frame| matches!(frame, Frame::Crypto { .. });
    assert!(!frames(&peer).any(ticket), "a ticket to come again with");
}

struct Again;
impl wire::Play for Again {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let client = tls::client(None).into();
        for number in 0..3 {
            whole(net, &client, number);
        }
        assert!(net.drive.work.host.closed.is_empty());
    }
}

#[test]
fn again() {
    wire::run(Again, Some(stream::Side::Client));
}

struct Stale;
impl wire::Play for Stale {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::tls::server;
        let client = tls::client(None).into();
        let mut other = server(None);
        other.send_tls13_tickets = 1;
        let other = other.into();
        let kinds = [(); 2].map(|()| shake(&client, &other));
        let want = [rustls::HandshakeKind::Full, rustls::HandshakeKind::Resumed];
        assert_eq!(kinds, want.map(Some), "it has a ticket in its hand now");
        for number in 0..2 {
            whole(net, &client, number);
        }
        assert!(net.drive.work.host.closed.is_empty());
    }
}

#[test]
fn stale() {
    wire::run(Stale, Some(stream::Side::Client));
}
