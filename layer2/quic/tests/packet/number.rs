use crate::common::peer;
use crate::common::suite::peers::{
    packet::{bytes, initial, initial_key},
    tls,
};
use dope_quic::conn::Packets;
use std::time::Instant;

use dope_quic::conn::life::options;
use dope_quic::wire::packet::cid;

#[test]
fn fit_one_byte() {
    let (_, key) = peer::raw(0x71).expect("fixed Ed25519 seed must construct");
    let dcid = cid::Id::try_from(bytes::WIDTH_DCID).expect("bounded destination CID");
    let scid = cid::Id::try_from(bytes::WIDTH_SCID).expect("bounded source CID");
    let mut client = tls::client(key)
        .expect("the fixture must admit its native client configuration")
        .connect::<0, Vec<u8>>(dcid, scid, options::Options::default())
        .expect("the fixture must construct a client connection");
    let (flight, result) = Packets::new(&mut client).send(Instant::now());
    result.expect("configured client journals must admit the first Initial");
    assert_eq!(flight.len(), 2, "fragmented ClientHello");
    let open = initial_key(&bytes::WIDTH_DCID, rustls::Side::Server).expect("client key admission");
    for (expected, mut wire) in (0..).zip(flight) {
        assert_eq!(wire.as_ref().len(), 1_200, "Initial padding remains exact");
        let (number, opened) = initial(wire.as_mut())
            .expect("client Initial")
            .decrypt(&open, expected)
            .expect("derived Initial keys must authenticate the client packet")
            .into_bound();
        assert_eq!(number.get(), expected);
        let (wire, _) = opened.into_parts();
        assert_eq!(
            (wire[0] & 0x03) + 1,
            1,
            "packet-number planning, header encoding, and protection must share the one-byte proof"
        );
    }
}
