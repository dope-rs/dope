use dope_manifold::io;
use std::convert;

const SIZES: [usize; 9] = [0, 1, 4095, 4096, 10_240, 16_384, 3, 40_000, 5000];

struct Back;

struct Plan {
    lead: usize,
    copy: bool,
    left: usize,
    asked: usize,
}

impl<'d> dope_tls::Secure<'d, dope_tls::Server<'d>> for Back {
    fn tls(host: &mut crate::Host<'d>, _: &mut Plan, _: u8) -> Option<dope_tls::Server<'d>> {
        host.server.clone()
    }
}

impl<'d> io::Protocol<'d> for Back {
    type Host = crate::Host<'d>;
    type Hold = Plan;
    type Work = ();
    type Load = Vec<u8>;
    type Error = convert::Infallible;
    const RX: usize = 20_000;
    const TX: usize = 20_000;
    const DUPLEX: bool = true;
    const FIRST: bool = false;

    fn open(_: &mut crate::Host<'d>, _: &mut Plan, _: io::Origin<'_>) -> Self {
        Self
    }

    fn turn<I: io::Io<'d, Peer = (), Load = Vec<u8>>>(
        &mut self,
        io::Turn { hold, mut io, .. }: io::Turn<'_, 'd, Self, I>,
    ) -> Result<io::Answer<I>, Self::Error> {
        loop {
            if hold.left == 0 {
                let (mut input, mut space) = io.split(());
                let Some(size) = input.bytes().first_chunk() else {
                    return Ok(io.read());
                };
                let size = u32::from_be_bytes(*size) as usize;
                if let Err(stall) = space.put(&vec![b'l'; hold.lead]) {
                    return Ok(io.again(stall));
                }
                assert!(input.take(4).is_some());
                (hold.left, hold.asked) = (size, hold.asked + 1);
                continue;
            }
            let count = hold.left.min(io.input().bytes().len());
            if count == 0 {
                return Ok(io.read());
            }
            let sent = if hold.copy {
                let bytes = io.input().bytes()[..count].to_vec();
                io.pour((), &bytes).inspect(|&count| {
                    assert!(io.input().take(count).is_some());
                })
            } else {
                io.echo((), hold.left)
            };
            match sent {
                Ok(count) => hold.left -= count,
                Err(stall) => return Ok(io.again(stall)),
            }
        }
    }
}

fn talk(suite: rustls::SupportedCipherSuite, lead: usize, copy: bool) -> Vec<usize> {
    use crate::{Row, peer::Pair};
    use dope::wake::Bell;
    use dope_tls::{Line, Wire};
    use std::io::Write;
    let pair = Pair::new(suite, None);
    let line = Line::new();
    let mut host = pair.host(Some(&line));
    let bell = Bell::new().expect("bell");
    let plan = Plan {
        lead,
        copy,
        left: 0,
        asked: 0,
    };
    let mut row = Row::<Wire<dope_tls::Server, Back>>::new(&mut host, bell.wake(0), 40_000, plan);
    let mut conn = pair.peer(false);
    let bodies = SIZES.map(crate::body);
    let asks: Vec<_> = bodies
        .iter()
        .flat_map(|body| [&(body.len() as u32).to_be_bytes()[..], body].concat())
        .collect();
    let answer: Vec<_> = bodies
        .iter()
        .flat_map(|body| [&vec![b'l'; lead][..], body].concat())
        .collect();
    let (mut asked, mut text, mut records) = (false, Vec::new(), Vec::new());
    let mut rest = Vec::new();
    for _ in 0..200 {
        use crate::peer::{read, send};
        use dope_manifold::io::Step;
        if !conn.is_handshaking() && !asked {
            conn.writer().write_all(&asks).expect("write");
            asked = true;
        }
        rest.extend(send(&mut conn));
        let count = rest.len().min(30_000 - row.wire.input.left().len());
        row.wire.input.land(&rest[..count]);
        rest.drain(..count);
        assert_ne!(row.step(&mut host), Step::Close);
        let sent = row.wire.output.send(usize::MAX);
        if asked {
            use crate::peer::sizes;
            records.extend(sizes(&sent));
        }
        text.extend(read(&mut conn, &sent));
        if text.len() == answer.len() {
            break;
        }
    }
    assert!(text == answer, "{lead} {copy}: {} bytes", text.len());
    assert_eq!((row.plan.asked, row.plan.left), (SIZES.len(), 0));
    records
}

#[test]
fn same() {
    use rustls::crypto::aws_lc_rs::cipher_suite::{
        TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384, TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256,
        TLS13_AES_128_GCM_SHA256, TLS13_CHACHA20_POLY1305_SHA256,
    };
    for suite in [
        TLS13_AES_128_GCM_SHA256,
        TLS13_CHACHA20_POLY1305_SHA256,
        TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,
        TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256,
    ] {
        for lead in [0, 1, 200, 9000] {
            let [copied, lent] = [true, false].map(|copy| talk(suite, lead, copy));
            assert_eq!(copied, lent, "{lead}");
        }
    }
}
