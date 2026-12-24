use dope_manifold::io;
use o3::data::bytes;
use std::{collections, convert};

const PLAIN: usize = 1 << 14;
const SIZES: [usize; 9] = [1, 4095, 4096, 4100, 9000, 16375, 16384, 20000, 40000];

struct Mux;

struct Plan {
    loads: Vec<Vec<u8>>,
    lead: usize,
    most: usize,
    /// unsent loads, `None` until the request
    left: Option<collections::VecDeque<bytes::Rest<Vec<u8>>>>,
}

impl<'d> dope_tls::Secure<'d, dope_tls::Server<'d>> for Mux {
    fn tls(host: &mut crate::Host<'d>, _: &mut Plan, _: u8) -> Option<dope_tls::Server<'d>> {
        host.server.clone()
    }
}

impl<'d> io::Protocol<'d> for Mux {
    type Host = crate::Host<'d>;
    type Hold = Plan;
    type Work = ();
    type Load = Vec<u8>;
    type Error = convert::Infallible;
    const RX: usize = 4096;
    const TX: usize = 65280;
    const DUPLEX: bool = true;
    const FIRST: bool = false;

    fn open(_: &mut crate::Host<'d>, _: &mut Plan, _: io::Origin<'_>) -> Self {
        Self
    }

    fn turn<I: io::Io<'d, Peer = (), Load = Vec<u8>>>(
        &mut self,
        io::Turn { hold, mut io, .. }: io::Turn<'_, 'd, Self, I>,
    ) -> Result<io::Answer<I>, Self::Error> {
        let mut input = io.input();
        if input.take(2).is_some() {
            hold.left = Some(hold.loads.iter().cloned().map(Into::into).collect());
            if let Err(stall) = io.space().put(&vec![b'l'; hold.lead]) {
                return Ok(io.again(stall));
            }
        }
        while let Some(left) = &mut hold.left
            && let Some(rest) = left.front_mut()
        {
            match io.frame::<9>((), rest, hold.most) {
                Ok((head, count)) => {
                    *head = *format!("{count:08}:")
                        .as_bytes()
                        .first_chunk()
                        .expect("head");
                    if rest.as_ref().is_empty() {
                        left.pop_front();
                    }
                }
                Err(stall) => return Ok(io.again(stall)),
            }
        }
        Ok(io.rest())
    }
}

impl Plan {
    fn records(&self) -> Vec<Vec<u8>> {
        let mut records = vec![vec![b'l'; self.lead]];
        for load in &self.loads {
            let mut rest = &load[..];
            while !rest.is_empty() {
                let record = records.last_mut().expect("one");
                let room = (PLAIN - record.len()).saturating_sub(9);
                let (part, tail) = rest.split_at(room.min(self.most).min(rest.len()));
                if part.is_empty() {
                    records.push(Vec::new());
                    continue;
                }
                record.extend(format!("{:08}:", part.len()).as_bytes());
                record.extend(part);
                rest = tail;
            }
        }
        records
    }
}

fn talk(suite: rustls::SupportedCipherSuite, over: usize) {
    use crate::peer::Pair;
    use dope::wake::Bell;
    use dope_tls::Line;
    use std::io::Write;
    let pair = Pair::new(suite, None);
    let line = Line::new();
    let mut host = pair.host(Some(&line));
    let bell = Bell::new().expect("bell");
    for most in [5000, PLAIN] {
        for lead in [0, 1, 200, 16380] {
            use crate::{
                Row, body,
                peer::{read, sizes},
            };
            use dope_tls::Wire;
            let plan = Plan {
                loads: SIZES.map(body).into(),
                lead,
                most,
                left: None,
            };
            let mut row =
                Row::<Wire<dope_tls::Server, Mux>>::new(&mut host, bell.wake(0), 200_000, plan);
            let mut conn = pair.peer(false);
            let mut sent = Vec::new();
            for step in 0..12 {
                use crate::peer::send;
                use dope_manifold::io::Step;
                if !conn.is_handshaking() && row.plan.left.is_none() {
                    conn.writer().write_all(b"go").expect("write");
                }
                row.wire.input.land(&send(&mut conn));
                assert_ne!(row.step(&mut host), Step::Close);
                sent = row.wire.output.send(usize::MAX);
                if row.plan.left.as_ref().is_some_and(|left| left.is_empty()) {
                    break;
                }
                assert!(step < 11, "nothing sent");
                read(&mut conn, &sent);
            }
            let records = row.plan.records();
            let text = records.concat();
            assert!(read(&mut conn, &sent) == text, "{lead} {most}");
            let told: Vec<_> = records.iter().map(|text| text.len() + over).collect();
            assert!(sizes(&sent).ends_with(&told), "{lead} {most}");
        }
    }
}

#[test]
fn new() {
    use rustls::crypto::aws_lc_rs::cipher_suite::{
        TLS13_AES_128_GCM_SHA256, TLS13_AES_256_GCM_SHA384, TLS13_CHACHA20_POLY1305_SHA256,
    };
    talk(TLS13_AES_128_GCM_SHA256, 17);
    talk(TLS13_AES_256_GCM_SHA384, 17);
    talk(TLS13_CHACHA20_POLY1305_SHA256, 17);
}

#[test]
fn old() {
    use rustls::crypto::aws_lc_rs::cipher_suite::{
        TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384, TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
        TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256,
    };
    talk(TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256, 24);
    talk(TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384, 24);
    talk(TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256, 16);
}
