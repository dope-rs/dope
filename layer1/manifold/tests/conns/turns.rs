use crate::{common, own, wrap::layers};
use dope::wake;
use dope_manifold::{io, keep};
use dope_test::play;

struct Sum;

impl<'d> io::Protocol<'d> for Sum {
    type Host = ();
    type Hold = ();
    type Work = ();
    type Load = &'d [u8];
    type Error = io::Why;
    const RX: usize = 256;
    const TX: usize = 256;
    const DUPLEX: bool = false;
    const FIRST: bool = false;

    fn open(_: &mut (), _: &mut (), _: io::Origin) -> Self {
        Self
    }

    fn turn<I: io::Io<'d, Peer = (), Load = Self::Load>>(
        &mut self,
        io::Turn { mut io, .. }: io::Turn<'_, 'd, Self, I>,
    ) -> Result<io::Answer<I>, io::Why> {
        let (mut input, mut out) = io.split(());
        let Some(end) = input.bytes().iter().position(|&b| b == b'\n') else {
            return Ok(io.rest());
        };
        let line = str::from_utf8(&input.bytes()[..end]).expect("line");
        let (a, b) = line.split_once(' ').expect("pair");
        let sum =
            a.parse::<u64>().expect("first number") + b.parse::<u64>().expect("second number");
        if let Err(stall) = out.put(format!("{sum}\n").as_bytes()) {
            return Ok(io.again(stall));
        }
        input.take(end + 1).expect("line");
        Ok(io.rest())
    }
}

#[test]
fn pipeline() {
    common::run::<common::Own<Sum, true>, _>(1, own::DEPTH, |t| {
        t.open();
        let out = t.talk(&[b"1 2\n3 4\n5 6\n"], usize::MAX);
        assert_eq!(out, b"3\n7\n11\n");
        assert_eq!(&t.asked()[2..], [play::What::Send, play::What::Recv]);
        assert_eq!(t.talk(&[b"7 ", b"8", b"\n9 9\n1"], 1), b"15\n18\n");
        assert_eq!(t.talk(&[b" 1\n"], usize::MAX), b"2\n");
    });
}

#[test]
fn edges() {
    let bytes: Vec<_> = (0..120)
        .flat_map(|i| format!("{i} {i}\n").into_bytes())
        .collect();
    let sums: Vec<_> = (0..120)
        .flat_map(|i| format!("{}\n", i * 2).into_bytes())
        .collect();
    for cut in 1..=200 {
        common::run::<common::Own<Sum, true>, _>(1, own::DEPTH, |t| {
            t.open();
            let parts: Vec<_> = bytes.chunks(cut).collect();
            assert_eq!(t.talk(&parts, 7), sums, "cut {cut}");
        });
    }
}

struct Echo;

impl<'d> io::Protocol<'d> for Echo {
    type Host = ();
    type Hold = ();
    type Work = ();
    type Load = &'d [u8];
    type Error = io::Why;
    const RX: usize = 64;
    const TX: usize = 64;
    const DUPLEX: bool = false;
    const FIRST: bool = false;

    fn open(_: &mut (), _: &mut (), _: io::Origin) -> Self {
        Self
    }

    fn turn<I: io::Io<'d, Peer = (), Load = Self::Load>>(
        &mut self,
        io::Turn { mut io, .. }: io::Turn<'_, 'd, Self, I>,
    ) -> Result<io::Answer<I>, io::Why> {
        use o3::data::bytes::write::Scribe;
        let (mut input, out) = io.split(());
        let len = match input.bytes() {
            [len, rest @ ..] if rest.len() > usize::from(*len) => usize::from(*len),
            _ => return Ok(io.rest()),
        };
        if let Err(stall) = out.fits(len as u32 + 1) {
            return Ok(io.again(stall));
        }
        let Some([len, key, body @ ..]) = input.take(len + 2) else {
            return Err(Self::Error::Never);
        };
        let mut back = out.window();
        back.put([*len]).expect("length");
        for b in body {
            back.put([*b ^ *key]).expect("payload");
        }
        back.keep();
        Ok(io.rest())
    }
}

#[test]
fn echo() {
    fn frame(key: u8, text: &[u8]) -> Vec<u8> {
        [text.len() as u8, key]
            .into_iter()
            .chain(text.iter().map(|b| b ^ key))
            .collect()
    }
    let bytes = [frame(7, b"hello"), frame(99, b"world!")].concat();
    common::run::<common::Own<Echo, true>, _>(1, own::DEPTH, |t| {
        t.open();
        assert_eq!(
            t.talk(&[&bytes[..4], &bytes[4..]], usize::MAX),
            b"\x05hello\x06world!"
        );
        assert_eq!(t.talk(&[&bytes[..7]], usize::MAX), b"\x05hello");
        assert_eq!(&t.asked()[5..], [play::What::Send, play::What::Recv]);
    });
}

struct Put;

impl<'d> io::Protocol<'d> for Put {
    type Host = ();
    type Hold = ();
    type Work = keep::Plain<(Option<usize>, u64)>;
    type Load = &'d [u8];
    type Error = io::Why;
    const RX: usize = 16;
    const TX: usize = 32;
    const DUPLEX: bool = false;
    const FIRST: bool = false;

    fn open(_: &mut (), _: &mut (), _: io::Origin) -> Self {
        Self
    }

    fn turn<I: io::Io<'d, Peer = (), Load = Self::Load>>(
        &mut self,
        io::Turn { mut io, work, .. }: io::Turn<'_, 'd, Self, I>,
    ) -> Result<io::Answer<I>, io::Why> {
        let (left, sum) = &mut work.keep().0;
        let mut input = io.input();
        if left.is_none() {
            let Some(end) = input.bytes().iter().position(|&b| b == b'\n') else {
                return Ok(io.rest());
            };
            let head = input.take(end + 1).expect("head");
            let digits = str::from_utf8(&head[..end]).expect("digits");
            *left = Some(digits.parse().expect("length"));
        }
        let left = left.as_mut().expect("length");
        let n = (*left).min(input.bytes().len());
        for &byte in input.take(n).expect("body").iter() {
            *sum += u64::from(byte);
        }
        *left -= n;
        if *left > 0 {
            return Ok(io.read());
        }
        match io.space().put(format!("{sum}\n").as_bytes()) {
            Ok(()) => Ok(io.rest()),
            Err(stall) => Ok(io.again(stall)),
        }
    }
}

#[test]
fn body() {
    let mut bytes = b"1000\n".to_vec();
    bytes.extend([1; 1000]);
    common::run::<common::Own<Put, true>, _>(1, own::DEPTH, |t| {
        t.open();
        let chunks: Vec<_> = bytes.chunks(16).collect();
        assert_eq!(t.talk(&chunks, usize::MAX), b"1000\n");
    });
}

struct Hello(Option<layers::Tls<Sum>>);

impl<'d> io::Protocol<'d> for Hello {
    type Host = ();
    type Hold = ();
    type Work = (keep::Plain<keep::Message>, ());
    type Load = &'d [u8];
    type Error = io::Why;
    const RX: usize = layers::Tls::<Sum>::RX;
    const TX: usize = layers::Tls::<Sum>::TX;
    const DUPLEX: bool = false;
    const FIRST: bool = false;

    fn open(_: &mut (), _: &mut (), _: io::Origin) -> Self {
        Self(None)
    }

    fn turn<I: io::Io<'d, Peer = (), Load = Self::Load>>(
        &mut self,
        io::Turn {
            io: mut link,
            hold,
            host,
            work,
        }: io::Turn<'_, 'd, Self, I>,
    ) -> Result<io::Answer<I>, io::Why> {
        use crate::common::FROM;
        if let Some(tls) = &mut self.0 {
            return tls.turn(io::Turn {
                io: link,
                hold,
                host,
                work,
            });
        }
        assert_eq!(link.input().take(1).expect("hello"), b"C");
        link.space().put(b"S").map_err(|s| s.why())?;
        self.0 = Some(layers::Tls::open(host, hold, FROM));
        Ok(link.rest())
    }
}

#[test]
fn tls() {
    for size in 1..20 {
        use crate::wrap::layers::wrap;
        let wire = wrap(b"1 2\n30 40\n500 600\n7 8\n", size);
        for cut in 1..20 {
            common::run::<common::Own<Hello, true>, _>(1, own::DEPTH, |t| {
                use crate::wrap::layers::plain;
                t.open();
                assert_eq!(t.talk(&[b"C"], 1), b"S");
                let chunks: Vec<_> = wire.chunks(cut).collect();
                let out = t.talk(&chunks, 3);
                assert_eq!(plain(&out), b"3\n70\n1100\n15\n", "size {size} cut {cut}");
            });
        }
    }
}

struct Tell;

impl<'d> io::Protocol<'d> for Tell {
    type Host = common::Host<(Option<wake::Wake<'d>>, Vec<u8>)>;
    type Hold = ();
    type Work = ();
    type Load = &'d [u8];
    type Error = io::Why;
    const RX: usize = 16;
    const TX: usize = 16;
    const DUPLEX: bool = true;
    const FIRST: bool = true;

    fn open(_: &mut Self::Host, _: &mut (), _: io::Origin) -> Self {
        Self
    }

    fn turn<I: io::Io<'d, Peer = (), Load = Self::Load>>(
        &mut self,
        io::Turn { host, mut io, .. }: io::Turn<'_, 'd, Self, I>,
    ) -> Result<io::Answer<I>, io::Why> {
        use dope_manifold::io::Stall;
        let (first, seen) = &mut host.0;
        let Some(&mut [byte]) = io.input().take(1) else {
            first.get_or_insert(io.wake());
            return Ok(if io.is_ended() { io.close() } else { io.rest() });
        };
        seen.push(byte);
        if byte.is_ascii_uppercase() {
            io.space().put(&[byte]).map_err(|s| s.why())?;
        }
        Ok(io.again(Stall::new(Self::Error::Spent)))
    }
}

#[test]
fn share() {
    common::run::<common::Own<Tell, true>, _>(2, own::DEPTH, |t| {
        use std::mem::take;
        t.fill(2);
        let first = t.lab.work.host.0.0.expect("first row");
        t.peer(0).bytes(b"abCd");
        t.peer(1).bytes(b"xy");
        for told in [&b"ax"[..], b"by", b"C"] {
            first.wake();
            t.lab.pass();
            assert_eq!(take(&mut t.lab.work.host.0.1), told);
        }
        t.lab.pass();
        let seen = take(&mut t.lab.work.host.0.1);
        assert_eq!(
            seen, b"d",
            "whoever speaks both ways waits for no answer of his"
        );
        t.lab.pass();
        assert!(t.lab.work.host.0.1.is_empty());
        assert_eq!(t.peer(0).sent(1), b"C");
        t.lab.pass();
        assert!(t.lab.work.host.0.1.is_empty());
    });
}
