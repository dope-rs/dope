use dope::wake;
use dope_manifold::io::{self, Io as _};
use dope_test::play;
use o3::data::bytes::write::Scribe as _;

#[test]
fn window() {
    for size in [0, 16, 64] {
        use dope_manifold::io::{Apart, Space};
        let mut window = [0; 64];
        let mut end = 0;
        let mut space = Space::<Apart>::new(&mut window[..size], &mut end);
        assert_eq!(space.left(), size);
        assert!(space.fits(size as u32).is_ok());
        assert!(space.put(&[1; 64][..size]).is_ok());
        assert_eq!(space.left(), 0);
        let why = if size == 0 {
            io::Why::Never
        } else {
            io::Why::Room
        };
        assert_eq!(space.fits(1).map_err(|stall| stall.why()), Err(why));
        let next = Space::<Apart>::new(&mut window[..size], &mut end);
        assert_eq!(next.left(), 0);
        assert_eq!(next.fits(1).map_err(|stall| stall.why()), Err(why));
    }
}

#[test]
fn left() {
    let bell = wake::Bell::new().expect("bell");
    let mut wire = play::Wire::new(bell.wake(0), 64);
    let mut turn = wire.lend::<&[u8]>();
    let mut space = turn.space();
    assert!(space.put(&[1; 16]).is_ok());
    assert_eq!(space.left(), 48);
    assert_eq!(turn.space().left(), 48);
    assert_eq!(wire.send(), [1; 16]);
    assert_eq!(wire.lend::<&[u8]>().space().left(), 64);
}

#[test]
fn fits() {
    let bell = wake::Bell::new().expect("bell");
    let mut wire = play::Wire::new(bell.wake(0), 64);
    let mut turn = wire.lend::<&[u8]>();
    let space = turn.space();
    assert!(space.fits(64).is_ok());
    assert!(space.fits(65).is_err());
    assert!(space.fits(u32::MAX).is_err());
    assert_eq!(space.left(), 64);
}

#[test]
fn why() {
    let bell = wake::Bell::new().expect("bell");
    let mut wire = play::Wire::new(bell.wake(0), 64);
    let blank = wire.lend::<&[u8]>().space().fits(65);
    assert_eq!(blank.map_err(|stall| stall.why()), Err(io::Why::Never));
    let mut turn = wire.lend::<&[u8]>();
    let mut space = turn.space();
    assert!(space.put(b"x").is_ok());
    let Err(stall) = space.fits(64) else {
        panic!("no room is left")
    };
    assert_eq!(stall.why(), io::Why::Room);
    assert_eq!(
        turn.again(stall).open().step(),
        io::Step::Again(io::Why::Room)
    );
}

#[test]
fn keep() {
    let bell = wake::Bell::new().expect("bell");
    let mut wire = play::Wire::new(bell.wake(0), 64);
    let mut turn = wire.lend::<&[u8]>();
    let mut space = turn.space();
    let mut out = space.lend().window();
    out.put(b"abc").expect("write");
    assert_eq!(space.left(), 64);
    let mut out = space.lend().window();
    out.put(b"abc").expect("write");
    out.keep();
    assert_eq!(space.left(), 61);
    let mut out = space.lend().window();
    assert!(out.put([1; 62]).is_err());
    assert_eq!(space.left(), 61);
    assert_eq!(wire.send(), b"abc");
}

#[test]
fn part() {
    let bell = wake::Bell::new().expect("bell");
    let mut wire = play::Wire::new(bell.wake(0), 64);
    let mut turn = wire.lend::<&[u8]>();
    let mut space = turn.space();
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
    assert_eq!(wire.send(), b"length 004\nbody!");
}

#[test]
fn pour() {
    let bell = wake::Bell::new().expect("bell");
    let mut wire = play::Wire::new(bell.wake(0), 60);
    let mut turn = wire.lend::<&[u8]>();
    assert_eq!(turn.pour((), &[1; 100]).ok(), Some(60));
    let more = turn.pour((), b"x").map_err(|stall| stall.why());
    assert_eq!(more, Err(io::Why::Room));
    assert_eq!(turn.pour((), b"").ok(), Some(0));
    assert_eq!(wire.send(), [1; 60]);
}

fn write<'d, I: io::Io<'d, Peer = ()>>(mut io: I) -> io::Answer<I> {
    if let Err(stall) = io.space().put(b"x") {
        return io.again(stall);
    }
    io.rest()
}

#[test]
fn give() {
    let bell = wake::Bell::new().expect("bell");
    let mut wire = play::Wire::new(bell.wake(0), 1);
    assert_eq!(write(wire.lend::<&[u8]>()).open().step(), io::Step::Rest);
    assert_eq!(
        write(wire.lend::<&[u8]>()).open().step(),
        io::Step::Again(io::Why::Room)
    );
}

#[test]
fn pass() {
    use dope::timer::Span;
    let bell = wake::Bell::new().expect("bell");
    let mut wire = play::Wire::new(bell.wake(0), 64);
    let mut turn = wire.lend::<&[u8]>();
    let said = (&mut turn).rest().open();
    assert_eq!(said.pass(turn).open().step(), io::Step::Rest);
    wire.land(b"x");
    let mut turn = wire.lend::<&[u8]>();
    let due = turn.now().after(Span::ms(10));
    let said = (&mut turn).rest().by(due).open().pass(turn).open();
    assert_eq!(said.step(), io::Step::Read);
    assert_eq!(said.due(), due);
}
