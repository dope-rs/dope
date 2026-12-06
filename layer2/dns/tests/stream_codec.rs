use dope_dns::{Error, Prefix};

#[test]
fn keeps_frame_lengths() {
    assert_eq!(Prefix::required(&[0, 3, 7, 8, 9]).get(), 5);
    assert_eq!(Prefix::required(&[0xff, 0xff]).get(), 65_537);
}

#[test]
fn keeps_truncated_lengths() {
    for (wire, required) in [(&[0][..], 2), (&[0, 3, 7][..], 5)] {
        assert_eq!(
            Prefix::finish(wire),
            Err(Error::Truncated {
                actual: wire.len(),
                required
            }),
        );
    }
}
