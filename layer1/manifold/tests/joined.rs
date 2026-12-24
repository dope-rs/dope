use dope_manifold::io;

/// random payload and frame sizes, read in random parts
#[test]
fn pieces() {
    for seed in 1..2_000 {
        use dope_test::Dice;
        let mut dice = Dice(seed);
        let most = 1 + dice.roll(300);
        let (mut wire, mut parts, mut whole) = (Vec::new(), Vec::new(), Vec::new());
        for at in 0..1 + dice.roll(40) {
            let [head, size, tail] = [dice.roll(9), dice.roll(most), dice.roll(5)];
            wire.extend(vec![b'<'; head]);
            wire.extend(vec![at as u8 + 128; size]);
            wire.extend(vec![b'>'; tail]);
            whole.extend(vec![at as u8 + 128; size]);
            parts.push((head..head + size, head + size + tail));
        }
        let (mut start, mut text, mut seen) = (0, io::Joined::default(), Vec::new());
        let size = wire.len();
        for (at, (part, all)) in parts.into_iter().enumerate() {
            let place = start as usize;
            let mut input = io::Input::new(&mut wire[place..], &mut start);
            if part.is_empty() {
                text.pass(all);
            } else {
                text.join(&mut input, part, all);
            }
            if dice.roll(3) == 0 {
                let count = dice.roll(text.len() + 1);
                seen.extend_from_slice(&input.bytes()[..count]);
                text.leave(&mut input, count);
                assert!(text.end() <= text.len() + io::Joined::GAP, "{seed} {at}");
            }
            if dice.roll(9) == 0 {
                text.close(&mut input);
                assert_eq!(text.end(), text.len());
            }
        }
        assert_eq!(start as usize + text.end(), size, "{seed}");
        seen.extend_from_slice(&wire[start as usize..][..text.len()]);
        assert!(seen == whole, "{seed}");
    }
}

/// a single piece stays in place; of two the shorter moves
#[test]
fn moves() {
    let (mut wire, mut start) = (*b"[a]<bcd><e>", 0);
    let mut text = io::Joined::default();
    let mut input = io::Input::new(&mut wire, &mut start);
    text.join(&mut input, 1..2, 3);
    assert_eq!((input.bytes(), text.end()), (&b"a]<bcd><e>"[..], 2));
    text.join(&mut input, 1..4, 5);
    assert_eq!((input.bytes(), text.end()), (&b"abcd><e>"[..], 5));
    text.join(&mut input, 1..2, 3);
    assert_eq!((input.bytes(), text.end()), (&b"abcde<e>"[..], 8));
    text.leave(&mut input, 5);
    assert_eq!((start, text.end()), (11, 0));
}
