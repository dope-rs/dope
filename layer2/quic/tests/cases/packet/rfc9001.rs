use crate::common::{peer, suite::peers::packet::bytes};
use dope_quic::security::crypto::error::Error;
use dope_quic::security::qkdf::Initial;
use dope_quic::wire::packet::long;
use peer::sealer;

#[test]
fn server_initial_vector() {
    let opener = Initial::try_new(bytes::RFC_DCID)
        .expect("initial derivation")
        .try_server()
        .expect("server key admission");
    let mut sealer = sealer::Raw::initial(bytes::RFC_DCID, rustls::Side::Server, 1)
        .expect("packet number one is inside QUIC's packet-number domain");
    let header = bytes::RFC_HEADER;
    let sealed = sealer
        .seal(header, bytes::RFC_PAYLOAD, 1, header.len() - 2, 2)
        .expect("the RFC two-byte packet-number field must seal");
    assert_eq!(sealed.as_slice(), bytes::RFC_WIRE);

    let mut wire = bytes::RFC_WIRE.to_vec();
    let parsed = long::Parsed::parse(wire.as_mut_slice())
        .expect("the RFC vector must contain exactly one long-header packet");
    let packet = match parsed {
        long::Parsed::Initial(packet) => Some(packet),
        _ => None,
    }
    .expect("the RFC server Initial must refine to Initial");
    let opened = packet
        .decrypt(&opener, 0)
        .expect("the RFC server Initial key must authenticate the vector");
    assert_eq!(opened.number(), 1);
    assert_eq!(opened.body(), bytes::RFC_PAYLOAD);
    let (_, wire, body) = opened.into_parts();
    assert_eq!(&wire[..body.start], bytes::RFC_HEADER);
}

#[test]
fn errors_in_order() {
    let opener = Initial::try_new(&[])
        .expect("initial keys")
        .try_client()
        .expect("client key");
    let mut sealer = sealer::Raw::initial(&[], rustls::Side::Client, 0).expect("Initial keys");
    let header = [0xcc, 0, 0, 0, 1, 0, 0, 0, 49, 0];
    let wire = sealer
        .seal(&header, &[0; 32], 0, 9, 1)
        .expect("sealed Initial");
    let mut short = header[..9].to_vec();
    short[8] = 19;
    short.resize(28, 0);
    let mut tampered = wire.clone();
    *tampered.last_mut().expect("authentication tag") ^= 1;
    for (mut wire, next, error) in [
        (
            short,
            u64::MAX,
            Error::Sample {
                actual: 28,
                required: 29,
            },
        ),
        (
            wire.clone(),
            u64::MAX,
            Error::Number {
                next: u64::MAX,
                truncated: 0,
                width: 1,
            },
        ),
        (tampered, 0, Error::Decrypt(rustls::Error::DecryptError)),
        (
            wire,
            0,
            Error::ReservedBits {
                actual: 0x0c,
                mask: 0x0c,
            },
        ),
    ] {
        let packet = match long::Parsed::parse(wire.as_mut_slice()).expect("long packet") {
            long::Parsed::Initial(packet) => Some(packet),
            _ => None,
        }
        .expect("Initial packet");
        assert_eq!(packet.decrypt(&opener, next).err(), Some(error));
    }
}
