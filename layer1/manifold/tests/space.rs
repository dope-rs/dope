use dope::{queue, wake};
use dope_manifold::io::{self, Out as _};
use dope_test::play;
use o3::data::bytes::write::Scribe as _;

#[test]
fn window() {
    for size in [0, 16, 64] {
        use dope::queue::Space;
        let mut window = [0; 64];
        let mut end = 0;
        let mut space = Space::new(&mut window[..size], &mut end);
        assert_eq!(space.spare(), size);
        assert_eq!(space.put(&[1; 64][..size]), Ok(()));
        assert_eq!(space.spare(), 0);
        assert_eq!(space.put(&[1]), Err(queue::Full));
        let mut next = Space::new(&mut window[..size], &mut end);
        assert_eq!(next.spare(), 0);
        assert_eq!(next.put(&[1]), Err(queue::Full));
    }
}

#[test]
fn left() {
    let bell = wake::Bell::new().expect("bell");
    let mut wire = play::Wire::new(bell.wake(0), 64);
    let mut turn = wire.lend();
    let mut free = turn.out.space();
    assert_eq!(free.put(&[1; 16]), Ok(()));
    assert_eq!(free.spare(), 48);
    assert_eq!(turn.out.space().spare(), 48);
    drop(turn);
    assert_eq!(wire.send(), [1; 16]);
    assert_eq!(wire.lend().out.space().spare(), 64);
}

/// the step is that of the moment in which it is asked
#[test]
fn step() {
    use dope_manifold::io::Out;
    let bell = wake::Bell::new().expect("bell");
    let mut wire = play::Wire::new(bell.wake(0), 64);
    let mut turn = wire.lend();
    assert_eq!(turn.out.space().put(&[0; 65]), Err(queue::Full));
    assert_eq!(turn.out.tide().full(), io::Step::Stuck);
    assert_eq!(turn.out.space().put(b"x"), Ok(()));
    assert_eq!(turn.out.space().put(&[0; 64]), Err(queue::Full));
    assert_eq!(turn.out.tide().full(), io::Step::Room);
    drop(turn);
    wire.send();
    let mut turn = wire.lend();
    Out::<&[u8]>::fin(&mut turn.out);
    assert_eq!(turn.out.space().put(b"x"), Err(queue::Full));
    assert_eq!(turn.out.tide().full(), io::Step::Stuck);
}

#[test]
fn keep() {
    let bell = wake::Bell::new().expect("bell");
    let mut wire = play::Wire::new(bell.wake(0), 64);
    let mut turn = wire.lend();
    let mut space = turn.out.space();
    let mut out = space.lend().window();
    out.put(b"abc").expect("write");
    assert_eq!(space.spare(), 64);
    let mut out = space.lend().window();
    out.put(b"abc").expect("write");
    out.keep();
    assert_eq!(space.spare(), 61);
    let mut out = space.lend().window();
    assert!(out.put([1; 62]).is_err());
    assert_eq!(space.spare(), 61);
    drop(turn);
    assert_eq!(wire.send(), b"abc");
}

#[test]
fn part() {
    let bell = wake::Bell::new().expect("bell");
    let mut wire = play::Wire::new(bell.wake(0), 64);
    let mut turn = wire.lend();
    let mut space = turn.out.space();
    let mut out = space.lend().window();
    out.put(b"length ").expect("write");
    let size = out.hold().expect("three");
    out.put(b"\nbody").expect("write");
    *size = *b"004";
    out.keep();
    let mut text = space.lend().text();
    text.run("!, too long");
    text.truncate(1);
    assert_eq!(text.finish(), Ok(1));
    let mut text = space.lend().text();
    text.run([b'.'; 64]);
    assert_eq!(text.finish().err().map(|text| text.len()), Some(64));
    drop(turn);
    assert_eq!(wire.send(), b"length 004\nbody!");
}

/// a text goes out as far as there is room, and what is left stays in it
#[test]
fn send() {
    use dope_manifold::io::Text;
    use o3::data::bytes::Rest;
    let bell = wake::Bell::new().expect("bell");
    let mut wire = play::Wire::new(bell.wake(0), 60);
    wire.land(b"input");
    let bytes = [1; 100];
    let (mut none, mut from) = (0, 40);
    let mut turn = wire.lend();
    let texts: [Text<'_, '_, &[u8]>; 2] =
        [Text::Bytes(b"", &mut none), Text::Bytes(&bytes, &mut from)];
    for text in texts {
        assert_eq!(turn.out.send(text), Ok(()));
    }
    assert_eq!(from, 100);
    drop(turn);
    assert_eq!(wire.send(), [1; 60]);
    let mut turn = wire.lend();
    let mut load = Rest::from(&bytes[..58]);
    assert_eq!(turn.out.send(Text::Load(&mut load)), Ok(()));
    assert!(load.as_ref().is_empty());
    let turn = &mut *turn;
    let mut left = 4;
    let came: Text<'_, '_, &[u8]> = Text::Came(&mut turn.input, &mut left);
    assert_eq!(turn.out.send(came), Err(io::Step::Room));
    assert_eq!((left, turn.input.bytes()), (2, &b"put"[..]));
}
