use dope_quic::{errors::Code, wire::varint::VarInt};

#[test]
fn bounds_code() {
    assert!(Code::new(u64::MAX).is_none());
    assert_eq!(Code::MAX.get(), VarInt::MAX);
}
