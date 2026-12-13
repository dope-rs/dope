use dope_test::quic::wire::ShortHeader;

#[test]
fn observes_cid_width() {
    let mut plain = *b"\x4011111111protected";
    let routed = b"\x5f\x07BBBBBBBB";
    for (packet, cid) in [
        (&plain[..], &b"11111111"[..]),
        (&routed[..], &b"\x07BBBBBBBB"[..]),
    ] {
        assert_eq!(ShortHeader::new(packet).cid(cid.len()), Some(cid));
    }

    assert_eq!(ShortHeader::new(&plain).cid(0), None);
    assert_eq!(ShortHeader::new(&plain[..8]).cid(8), None);
    plain[0] = 0xc0;
    assert_eq!(ShortHeader::new(&plain).cid(8), None);
}
