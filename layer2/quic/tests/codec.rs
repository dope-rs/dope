use dope_quic::codec;

#[test]
fn varint() {
    use dope_quic::codec::Varint;
    for (value, raw) in [
        (0, &[0][..]),
        (63, &[63]),
        (64, &[0x40, 64]),
        (16383, &[0x7f, 0xff]),
        (16384, &[0x80, 0, 0x40, 0]),
        ((1 << 30) - 1, &[0xbf, 0xff, 0xff, 0xff]),
        (1 << 30, &[0xc0, 0, 0, 0, 0x40, 0, 0, 0]),
        ((1 << 62) - 1, &[0xff; 8]),
    ] {
        let n = Varint::new(value).expect("varint");
        assert_eq!((n.get(), n.size()), (value, raw.len()));
        assert_eq!(Varint::most(value), n);
        let bytes = match raw.len() {
            1 => n.wide::<1>().map(Vec::from),
            2 => n.wide::<2>().map(Vec::from),
            4 => n.wide::<4>().map(Vec::from),
            _ => n.wide::<8>().map(Vec::from),
        };
        assert_eq!(bytes.as_deref(), Some(raw));
        for cut in 0..raw.len() {
            let mut input = codec::Reader::new(&raw[..cut]);
            assert_eq!(input.varint(), Err(codec::Short));
        }
        for more in 0..9 {
            let bytes = [raw, &vec![0xff; more]].concat();
            let mut input = codec::Reader::new(&bytes);
            assert_eq!(input.varint(), Ok(n));
            assert_eq!(input.left(), more);
        }
    }
    let zero = codec::Reader::new(&[0x40, 0]).varint();
    assert_eq!(zero, Ok(Varint::ZERO));
    for (value, wide) in [(64, 1), (16384, 2), (1 << 30, 4)] {
        let n = Varint::new(value).expect("varint");
        let fits = [
            n.wide::<1>().is_some(),
            n.wide::<2>().is_some(),
            n.wide::<4>().is_some(),
            n.wide::<8>().is_some(),
        ];
        assert_eq!(fits, [1, 2, 4, 8].map(|size| size > wide), "{value}");
    }
    assert_eq!(Varint::new(1 << 62), None);
    assert_eq!(Varint::most(1 << 62), Varint::MAX);
    assert_eq!(Varint::MAX.get(), (1 << 62) - 1);
    assert_eq!(Varint::from(255u8).get(), 255);
    assert_eq!(Varint::from(u16::MAX).get(), 65_535);
    assert_eq!(Varint::from(u32::MAX).get(), u64::from(u32::MAX));
}

#[test]
fn reader() {
    let mut input = codec::Reader::new(&[0, 0, 1]);
    assert_eq!(input.left(), 3);
    assert_eq!(input.take(2), Ok(&[0, 0][..]));
    assert_eq!(input.byte(), Ok(1));
    assert!(input.is_empty());
    assert_eq!(input.take(1), Err(codec::Short));
    assert_eq!(input.byte(), Err(codec::Short));
    assert_eq!(input.varint(), Err(codec::Short));
    assert_eq!(input.block(), Err(codec::Short));
    assert_eq!(input.take(0), Ok(&[][..]));
    assert!(input.rest().is_empty());
    assert_eq!(input.left(), 0);
    let mut input = codec::Reader::new(&[2, 7, 8, 0x40, 1, 9, 2, 5]);
    assert_eq!(input.block(), Ok(&[7, 8][..]));
    assert_eq!(input.block(), Ok(&[9][..]));
    assert_eq!(input.block(), Err(codec::Short), "one byte of two");
    let mut input = codec::Reader::new(&[3, 4]);
    assert_eq!(input.rest(), [3, 4]);
    assert!(input.is_empty());
}
