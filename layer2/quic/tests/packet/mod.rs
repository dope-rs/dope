mod bounds;
mod control;
mod number;
mod protect;
mod recovery;
mod reset;
mod retry;
mod rfc9001;

#[test]
fn initial_after_handshake() {
    use crate::common::peer::Initial;
    use dope_quic::wire::{packet::long::Admission, varint::VarInt};

    let dcid = [7; 8];
    let mut wire = vec![0xe0, 0, 0, 0, 1, 8];
    wire.extend_from_slice(&dcid);
    wire.push(0);
    let length = 1200 - wire.len() - 2;
    wire.extend_from_slice(VarInt::from_usize(length).expect("length").pack().as_ref());
    wire.resize(1200, 0);
    assert!(Admission::try_new(wire.as_slice()).is_err());
    let initial = Initial::new(&dcid, &[3; 8], 0)
        .token(b"next")
        .seal(&[0])
        .expect("Initial");
    wire.extend_from_slice(&initial);
    let selected = Admission::try_new(wire.as_slice()).expect("coalesced Initial");
    assert_eq!(selected.token(), b"next");
    assert_eq!(selected.scid().into_slice(), &[3; 8]);
    assert_eq!(selected.into_inner().len(), wire.len());
}
