use crate::peer;
use dope::wake;
use dope_manifold::io::{self, layer};
use o3::data::bytes;
use std::{convert, io::Write as _};

const HEAD: usize = 9;
const PLAIN: usize = 1 << 14;

/// two bodies sent in frames like HTTP/2, alternating after each record
struct Files;

#[derive(Default)]
struct Plan {
    /// bytes before the first frame
    head: usize,
    left: [Option<bytes::Rest<Vec<u8>>>; 2],
    last: usize,
    /// the run that ends the output
    fin: Option<usize>,
    /// input length and end of input of each run
    runs: Vec<(usize, bool)>,
}

impl<'d> layer::Secure<'d, dope_tls::Server<'d>> for Files {
    fn tls(host: &mut crate::Host<'d>, _: &mut Plan, _: u8) -> Option<dope_tls::Server<'d>> {
        host.server.clone()
    }
}

impl Files {
    fn run<'w, O: io::Out<'w, Vec<u8>>>(
        plan: &mut Plan,
        wire: &mut io::Io<'w, '_, O>,
    ) -> Result<(), io::Step> {
        wire.units.spend().or(Err(io::Step::Spent))?;
        let count = wire.input.bytes().len();
        wire.input.take(count);
        if plan.fin == Some(plan.runs.len()) {
            wire.out.fin();
        }
        plan.runs.push((count, wire.seen.ended));
        if plan.head != 0 {
            if wire.out.space().put(&vec![b'h'; plan.head]).is_err() {
                return Err(wire.out.tide().full());
            }
            plan.head = 0;
        }
        let next = 1 - plan.last;
        for at in [next, plan.last] {
            let Some(rest) = &mut plan.left[at] else {
                continue;
            };
            plan.last = at;
            while !rest.as_ref().is_empty() {
                let Ok((head, _)) = wire.out.frame::<HEAD>(rest, PLAIN) else {
                    return Err(wire.out.tide().full());
                };
                *head = [b'0' + at as u8; HEAD];
            }
            plan.left[at] = None;
        }
        Ok(())
    }
}

impl<'d> io::Protocol<'d> for Files {
    type Host = crate::Host<'d>;
    type Hold = Plan;
    type Work = ();
    type Load = Vec<u8>;
    type Error = convert::Infallible;
    const RX: usize = PLAIN + HEAD;
    const TX: usize = 65_280;
    const DUPLEX: bool = true;
    const FIRST: bool = false;

    fn open(_: &mut crate::Host<'d>, _: &mut Plan, _: io::Origin<'_>) -> Self {
        Self
    }

    fn turn<'w, O: io::Out<'w, Vec<u8>>>(
        &mut self,
        io::Turn { hold, io: wire, .. }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, Self::Error> {
        let said = Self::run(hold, wire);
        Ok(said.err().unwrap_or(io::Step::Read).into())
    }
}

type Wire<'d> = dope_tls::Wire<'d, dope_tls::Server<'d>, Files>;

/// output of a turn: record sizes, and first byte and length of each text
#[derive(Debug, Eq, PartialEq)]
struct Said {
    records: Vec<usize>,
    texts: Vec<(u8, usize)>,
    /// `None` if the turn failed
    step: Option<io::Step>,
}

/// an open connection whose key lasts for sixteen records
struct Side<'d> {
    host: crate::Host<'d>,
    row: crate::Row<'d, Wire<'d>>,
    conn: rustls::Connection,
}

impl<'d> Side<'d> {
    /// `count` records were already sent
    fn new(bell: &'d wake::Bell, line: &'d dope_tls::Line<'d>, is_13: bool, count: usize) -> Self {
        use crate::{peer::Pair, records::short};
        use dope_manifold::io::Protocol as _;
        let suite = if is_13 {
            use rustls::crypto::aws_lc_rs::cipher_suite::TLS13_AES_128_GCM_SHA256;
            TLS13_AES_128_GCM_SHA256
        } else {
            use rustls::crypto::aws_lc_rs::cipher_suite::TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256;
            TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256
        };
        let pair = Pair::new(short(suite), None);
        let mut host = pair.host(Some(line));
        let conn = pair.peer(false);
        let row = crate::Row::new(&mut host, bell.wake(0), Wire::TX, Plan::default());
        let mut side = Self { host, row, conn };
        while side.conn.is_handshaking() || side.conn.wants_write() {
            side.land();
            side.turn();
        }
        for _ in 0..count {
            side.write(b"ask");
            side.land();
            assert_eq!(side.go([1, 0]).texts, [(b'0', HEAD + 1)]);
        }
        side.row.plan = Plan {
            head: 64,
            last: 1,
            ..Plan::default()
        };
        side
    }

    fn write(&mut self, bytes: &[u8]) {
        self.conn.writer().write_all(bytes).expect("text");
    }

    fn land(&mut self) {
        self.row.wire.input.land(&peer::send(&mut self.conn));
    }

    /// one turn over these bodies
    fn go(&mut self, sizes: [usize; 2]) -> Said {
        let body = |size| (size != 0).then(|| vec![b'.'; size].into());
        self.row.plan.left = sizes.map(body);
        self.turn()
    }

    fn turn(&mut self) -> Said {
        use std::io::Read as _;
        let step = self.row.run(&mut self.host).ok();
        let step = step.map(|said| said.pause.step);
        let bytes = self.row.wire.output.send(usize::MAX);
        let mut rest = &bytes[..];
        let (mut records, mut texts) = (Vec::new(), Vec::new());
        let mut is_over = false;
        while let Some(&[_, _, _, high, low]) = rest.first_chunk() {
            let size = 5 + usize::from(u16::from_be_bytes([high, low]));
            let (mut one, next) = rest.split_at(size);
            records.push(size);
            rest = next;
            let mut text = Vec::new();
            while !is_over && !one.is_empty() {
                self.conn.read_tls(&mut one).expect("a record");
                let Ok(state) = self.conn.process_new_packets() else {
                    is_over = true;
                    break;
                };
                is_over = state.peer_has_closed();
                let at = text.len();
                text.resize(at + state.plaintext_bytes_to_read(), 0);
                self.conn
                    .reader()
                    .read_exact(&mut text[at..])
                    .expect("text");
            }
            if let Some(&first) = text.first() {
                texts.push((first, text.len()));
            }
        }
        Said {
            records,
            texts,
            step,
        }
    }
}

const FULL: usize = 16_406;
const ROOM: Option<io::Step> = Some(io::Step::Room);
const SPENT: Option<io::Step> = Some(io::Step::Spent);
const READ: Option<io::Step> = Some(io::Step::Read);

/// with one record left on the key, the KeyUpdate comes before the next text
#[test]
fn renewal() {
    let bell = wake::Bell::new().expect("bell");
    let line = dope_tls::Line::new();
    for (units, records, texts, step) in [
        (
            u32::MAX,
            &[FULL, 27, 32][..],
            &[(b'h', PLAIN), (b'0', 10)][..],
            READ,
        ),
        (2, &[FULL], &[(b'h', PLAIN)], SPENT),
    ] {
        let mut side = Side::new(&bell, &line, true, 15);
        side.write(b"ask");
        side.land();
        side.row.wire.units = units;
        let said = side.go([16_312, 0]);
        assert_eq!((&said.records[..], &said.texts[..]), (records, texts));
        assert_eq!(said.step, step);
    }
    let mut side = Side::new(&bell, &line, false, 15);
    side.write(b"ask");
    side.land();
    let said = side.go([16_312, 0]);
    let step = Some(io::Step::Close);
    assert_eq!(
        (said.records, said.step),
        (vec![FULL + 7, 31], step),
        "no key"
    );
}

/// what follows a full window of text, still encrypted
#[derive(Clone, Copy, Debug)]
enum Behind {
    Nothing,
    Update,
    Cut,
    Broken,
    Text,
    Close,
}

/// it is handled before the next text is sent
#[test]
fn unopened() {
    let bell = wake::Bell::new().expect("bell");
    let line = dope_tls::Line::new();
    let whole = (PLAIN + HEAD, false);
    for (behind, records, runs, step) in [
        (
            Behind::Nothing,
            &[FULL, 32][..],
            &[whole, (0, false)][..],
            READ,
        ),
        (Behind::Update, &[FULL, 27, 32], &[whole, (0, false)], READ),
        (Behind::Cut, &[FULL, 32], &[whole, (0, false)], READ),
        (Behind::Broken, &[FULL, 24], &[whole], Some(io::Step::Close)),
        (Behind::Text, &[FULL, 32], &[whole, (100, false)], READ),
        (
            Behind::Close,
            &[FULL, 32, 24],
            &[whole, (0, true)],
            Some(io::Step::Close),
        ),
    ] {
        let mut side = Side::new(&bell, &line, true, 0);
        side.write(&[b'a'; PLAIN]);
        side.write(&[b'a'; HEAD]);
        let mut last = 0;
        match behind {
            Behind::Nothing | Behind::Broken => {}
            Behind::Update => side.conn.refresh_traffic_keys().expect("update"),
            Behind::Cut => {
                side.conn.refresh_traffic_keys().expect("update");
                last = 1;
            }
            Behind::Text => side.write(&[b'b'; 100]),
            Behind::Close => side.conn.send_close_notify(),
        }
        let mut bytes = peer::send(&mut side.conn);
        if matches!(behind, Behind::Broken) {
            bytes.extend([23, 3, 3, 0, 17]);
            bytes.extend([0; 17]);
        }
        let (now, late) = bytes.split_at(bytes.len() - last);
        side.row.wire.input.land(now);
        let said = side.go([16_312, 0]);
        assert_eq!(said.records, records, "{behind:?}");
        assert_eq!((said.step, &side.row.plan.runs[..]), (step, runs));
        if last != 0 {
            side.row.wire.input.land(late);
            assert_eq!(side.turn().records, [], "{behind:?}");
            assert_eq!(side.go([1, 0]).records, [27, 32], "{behind:?}");
        }
    }
}

/// space left after a full record: a one-byte frame needs ten, and no record is empty
#[test]
fn least() {
    const MARGIN: usize = 94;
    let bell = wake::Bell::new().expect("bell");
    let line = dope_tls::Line::new();
    for (more, runs) in (0..=10).zip([1].into_iter().chain([2; 10])) {
        let mut side = Side::new(&bell, &line, true, 0);
        side.write(b"ask");
        side.land();
        side.row.wire.output.bytes = vec![0; FULL + MARGIN + more].into();
        let said = side.go([20_000, 0]);
        let records = if more == 10 {
            vec![FULL, 32]
        } else {
            vec![FULL]
        };
        assert_eq!((said.records, said.step), (records, ROOM), "{more}");
        assert_eq!(side.row.plan.runs.len(), runs, "{more}");
    }
}

/// close_notify follows the record of its turn and is the last one
#[test]
fn fin() {
    let bell = wake::Bell::new().expect("bell");
    let line = dope_tls::Line::new();
    let mut side = Side::new(&bell, &line, true, 0);
    side.write(b"ask");
    side.land();
    side.row.plan.fin = Some(0);
    let said = side.go([16_312, 0]);
    assert_eq!((said.records, said.step), (vec![FULL, 24], ROOM));
    let mut side = Side::new(&bell, &line, true, 0);
    side.write(b"ask");
    side.land();
    side.row.plan.head = 0;
    side.row.plan.fin = Some(0);
    let full = side.row.wire.output.bytes.len() as u32;
    side.row.wire.output.end = full;
    let said = side.row.run(&mut side.host).expect("turn").pause.step;
    assert_eq!((Some(said), side.row.wire.output.end), (ROOM, full));
    side.row.wire.output.end = 0;
    let said = side.go([16_376, 0]);
    assert_eq!((said.records, said.step), (vec![24], ROOM));
}

/// the bodies alternate after each record
#[test]
fn turns() {
    let bell = wake::Bell::new().expect("bell");
    let line = dope_tls::Line::new();
    let mut side = Side::new(&bell, &line, true, 0);
    side.write(b"ask");
    side.land();
    let said = side.go([20_000, 1]);
    let texts = [(b'h', PLAIN), (b'1', 10 + 9 + 3689)];
    assert_eq!((&said.texts[..], said.step), (&texts[..], READ));
}

/// 300,000 bytes behind a head of 64: the records of each turn
#[test]
fn long() {
    let bell = wake::Bell::new().expect("bell");
    let line = dope_tls::Line::new();
    let mut side = Side::new(&bell, &line, true, 0);
    side.write(b"ask");
    side.land();
    let mut said = side.go([300_000, 0]);
    let mut sums = Vec::new();
    loop {
        sums.push((said.records.len(), said.records.iter().sum::<usize>()));
        if said.step == READ {
            break;
        }
        assert_eq!(said.step, ROOM);
        said = side.turn();
    }
    let turn = (4, 65_452);
    // the sixteenth record has used the key up
    assert_eq!(sums, [turn, turn, turn, turn, (4, 38_845 + 27)]);
}
