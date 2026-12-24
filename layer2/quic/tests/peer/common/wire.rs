use crate::common::rig;
use dope::timer;
use dope_quic::{endpoint, stream};
use dope_sys::socket::addr;
use dope_test::play;
use dope_tls::rustls;

pub(crate) fn other(end: stream::Side) -> stream::Side {
    match end {
        stream::Side::Client => stream::Side::Server,
        stream::Side::Server => stream::Side::Client,
    }
}

/// the network between our two ends, or between one of them and a peer
pub(crate) struct Net<'a, 'r, 'd, const WIDE: bool, const N: usize> {
    pub(crate) drive: &'a mut rig::Drive<'r, 'd, play::Engine, WIDE, N>,
    net: play::Net,
    pub(crate) now: timer::Tick,
    pub(crate) rest: timer::Span,
}

#[derive(Clone, Debug)]
pub(crate) struct Sent {
    pub(crate) from: stream::Side,
    pub(crate) to: addr::Internet,
    pub(crate) bytes: Vec<u8>,
}

pub(crate) trait Play {
    const MEMORY: usize = rig::MEMORY;

    fn play(self, net: &mut Wire<'_, '_, '_>);
}

pub(crate) type Wire<'a, 'r, 'd> = Net<'a, 'r, 'd, false, 16>;

/// a network for the app with wide packets and many streams
pub(crate) type Wide<'a, 'r, 'd> = Net<'a, 'r, 'd, true, 128>;

pub(crate) trait Broad {
    fn play(self, net: &mut Wide<'_, '_, '_>);
}

struct On<P>(P, play::Net, timer::Tick);

impl<P: Broad> rig::Case<play::Engine, true, 128> for On<P> {
    fn play(self, drive: &mut rig::Drive<'_, '_, play::Engine, true, 128>) {
        let mut net = Net::new(drive, self.1, self.2);
        net.pass();
        self.0.play(&mut net);
    }
}

impl<P: Play> rig::Case<play::Engine, false, 16> for On<P> {
    const MEMORY: usize = P::MEMORY;

    fn play(self, drive: &mut rig::Drive<'_, '_, play::Engine, false, 16>) {
        let mut net = Net::new(drive, self.1, self.2);
        net.pass();
        self.0.play(&mut net);
    }
}

pub(crate) fn run(case: impl Play, end: Option<stream::Side>) {
    worker(case, end, endpoint::Worker::ONE);
}

pub(crate) fn worker(case: impl Play, end: Option<stream::Side>, worker: endpoint::Worker) {
    aged(case, end, worker, dope_test::Clock::up(1_000));
}

pub(crate) fn aged(
    case: impl Play,
    end: Option<stream::Side>,
    worker: endpoint::Worker,
    now: timer::Tick,
) {
    let mut run = played(case, now);
    run.far = end;
    run.worker = worker;
    run.mount::<play::Engine>();
}

/// both our ends with limited keys
pub(crate) fn keys(case: impl Play, limit: [u64; 2], end: Option<stream::Side>) {
    let mut run = played(case, dope_test::Clock::up(1_000));
    run.tls.keys = Some(limit);
    run.far = end;
    run.mount::<play::Engine>();
}

/// our server sends `certs` certificates, our dialer trusts them or not
pub(crate) fn chain(case: impl Play, certs: usize, trust: bool, end: Option<stream::Side>) {
    let mut run = played(case, dope_test::Clock::up(1_000));
    (run.tls.certs, run.tls.trust, run.far) = (certs, trust, end);
    run.mount::<play::Engine>();
}

/// our dialer has this TLS config
pub(crate) fn dials(case: impl Play, tls: rustls::ClientConfig, end: stream::Side) {
    let mut run = played(case, dope_test::Clock::up(1_000));
    (run.dials, run.far) = (Some(tls), Some(end));
    run.mount::<play::Engine>();
}

/// our server uses a door from `Server::config`
pub(crate) fn door(case: impl Play) {
    let mut run = played(case, dope_test::Clock::up(1_000));
    (run.tls.door, run.far) = (true, Some(stream::Side::Client));
    run.mount::<play::Engine>();
}

/// the app with wide packets and many streams
pub(crate) fn broad(case: impl Broad, end: Option<stream::Side>) {
    let mut run = played::<_, true, 128>(case, dope_test::Clock::up(1_000));
    run.far = end;
    run.mount::<play::Engine>();
}

fn played<P, const WIDE: bool, const N: usize>(
    case: P,
    now: timer::Tick,
) -> rig::Rig<On<P>, WIDE, N> {
    let mut run = rig::Rig::new(On(case, play::Net::new(), now));
    run.played = Some(Wire::homes());
    run
}

impl Wire<'_, '_, '_> {
    pub(crate) fn homes() -> [addr::Internet; 2] {
        [rig::address(2), rig::address(1)]
    }
}

/// a network as a test peer uses it, with either app
pub(crate) trait Line {
    fn now(&self) -> timer::Tick;
    /// connections opened by our dialer and our server
    fn opened(&self) -> [u32; 2];
    fn come(&mut self, end: stream::Side, from: addr::Internet, bytes: &[u8]);
    fn after(&mut self, ms: u64);
    fn pass(&mut self);
    fn sent(&mut self) -> Vec<Sent>;
}

impl<const WIDE: bool, const N: usize> Line for Net<'_, '_, '_, WIDE, N> {
    fn now(&self) -> timer::Tick {
        self.now
    }

    fn opened(&self) -> [u32; 2] {
        self.drive.work.host.opened
    }

    fn come(&mut self, end: stream::Side, from: addr::Internet, bytes: &[u8]) {
        Self::come(self, end, from, bytes);
    }

    fn after(&mut self, ms: u64) {
        Self::after(self, ms);
    }

    fn pass(&mut self) {
        Self::pass(self);
    }

    fn sent(&mut self) -> Vec<Sent> {
        Self::sent(self)
    }
}

impl<'a, 'r, 'd, const WIDE: bool, const N: usize> Net<'a, 'r, 'd, WIDE, N> {
    fn new(
        drive: &'a mut rig::Drive<'r, 'd, play::Engine, WIDE, N>,
        net: play::Net,
        now: timer::Tick,
    ) -> Self {
        Self {
            drive,
            net,
            now,
            rest: timer::Span::ZERO,
        }
    }

    pub(crate) fn pass(&mut self) {
        use dope::timer::Due;
        self.drive.work.ring.enter(self.now, Due::PAST);
        let step = self.drive.step(self.now).map(|rest| {
            self.drive.work.ring.enter(self.now, Due::PAST);
            self.rest = rest;
        });
        assert_eq!(step, Ok(()), "worker");
    }

    pub(crate) fn batches(&self, from: stream::Side) -> impl Iterator<Item = play::Batch> {
        use std::iter::from_fn;
        let at = from as u32 + 1;
        from_fn(move || {
            let is_out = self.net.at(at).is_flying(play::What::Packets);
            is_out.then(|| self.net.mail(at).batch(0, None))
        })
    }

    pub(crate) fn refuse(&self, from: stream::Side) -> Option<play::Batch> {
        use libc::EMSGSIZE;
        let at = from as u32 + 1;
        let is_out = self.net.at(at).is_flying(play::What::Packets);
        is_out.then(|| self.net.mail(at).batch(0, Some(EMSGSIZE)))
    }

    pub(crate) fn sent(&mut self) -> Vec<Sent> {
        let mut all = Vec::new();
        for from in [stream::Side::Client, stream::Side::Server] {
            for batch in self.batches(from) {
                let to = batch.to;
                let bytes = batch.packets.into_iter().map(|(_, bytes)| bytes);
                all.extend(bytes.map(|bytes| Sent { from, to, bytes }));
            }
        }
        all
    }

    pub(crate) fn give(&mut self, sent: &Sent) {
        self.come(
            other(sent.from),
            Wire::homes()[sent.from as usize],
            &sent.bytes,
        );
    }

    pub(crate) fn come(&mut self, end: stream::Side, from: addr::Internet, bytes: &[u8]) {
        self.net.mail(end as u32 + 1).packet(Some(from), bytes);
    }

    pub(crate) fn after(&mut self, ms: u64) {
        self.now = dope_test::Clock::end(self.now, timer::Span::ms(ms));
    }

    pub(crate) fn settle(&mut self) -> [usize; 2] {
        let mut count = [0; 2];
        for turn in 0.. {
            assert!(turn < 10_000, "it never rests: {count:?}");
            self.pass();
            let sent = self.sent();
            if sent.is_empty() && self.rest != timer::Span::ZERO {
                break;
            }
            for sent in &sent {
                count[sent.from as usize] += 1;
                self.give(sent);
            }
        }
        count
    }

    pub(crate) fn until(&mut self, ms: u64, answers: usize) -> u64 {
        let begun = self.now.ns();
        loop {
            self.settle();
            let took = (self.now.ns() - begun) / 1_000_000;
            if took >= ms || self.drive.work.host.answers.len() >= answers {
                return took;
            }
            let rest = self.rest.get().clamp(1, 100);
            self.after(rest.min(ms - took));
        }
    }

    pub(crate) fn noise(&mut self, noise: &mut Noise, ms: u64, answers: usize) -> u64 {
        let begun = self.now.ns();
        loop {
            self.pass();
            for sent in self.sent() {
                noise.take(sent, self.now.ns());
            }
            let took = (self.now.ns() - begun) / 1_000_000;
            if took >= ms || self.drive.work.host.answers.len() >= answers {
                return took;
            }
            let rest = self.rest.min(timer::Span::ms(ms - took));
            let next = dope_test::Clock::end(self.now, rest).ns();
            let next = noise.way.iter().fold(next, |t, (at, ..)| t.min(*at));
            let due = next.max(self.now.ns() + 1);
            self.now = dope_test::Clock::at(due);
            for (_, to, from, bytes) in noise.way.extract_if(.., |&mut (at, ..)| at <= due) {
                self.come(to, from, &bytes);
            }
        }
    }
}

pub(crate) const fn dice(seed: u64) -> dope_test::Dice {
    dope_test::Dice(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1)
}

pub(crate) fn fill(dice: &mut dope_test::Dice, count: usize) -> impl Iterator<Item = u8> {
    (0..count).map(move |_| dice.roll(256) as u8)
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum Harm {
    Loss(usize),
    Bent,
    Copies,
}

pub(crate) struct Noise {
    pub(crate) dice: dope_test::Dice,
    pub(crate) harm: Harm,
    pub(crate) twice: usize,
    pub(crate) delay: u64,
    pub(crate) more: u64,
    pub(crate) wide: usize,
    way: Vec<(u64, stream::Side, addr::Internet, Vec<u8>)>,
}

impl Noise {
    pub(crate) fn new(seed: u64) -> Self {
        Self {
            dice: dice(seed),
            harm: Harm::Loss(0),
            twice: 0,
            delay: 5_000,
            more: 0,
            wide: usize::MAX,
            way: Vec::new(),
        }
    }

    fn take(&mut self, sent: Sent, now: u64) {
        let home = Wire::homes()[sent.from as usize];
        let to = other(sent.from);
        let mut bytes = sent.bytes;
        let dice = &mut self.dice;
        let at = match self.harm {
            Harm::Loss(loss) => {
                if dice.is_hit(loss) || bytes.len() > self.wide {
                    return;
                }
                if dice.is_hit(self.twice) {
                    let at = now + (self.delay + dice.roll(self.more as usize + 1) as u64) * 1000;
                    self.way.push((at, to, home, bytes.clone()));
                }
                now + (self.delay + dice.roll(self.more as usize + 1) as u64) * 1000
            }
            Harm::Bent | Harm::Copies => {
                let (again, bent, cut, long) = if matches!(self.harm, Harm::Bent) {
                    (0, 10, 5, 5)
                } else {
                    (30, 0, 0, 0)
                };
                if dice.is_hit(again) {
                    for _ in 0..1 + dice.roll(20) {
                        let port = 100 + dice.roll(1000) as u16;
                        let from = if dice.is_hit(50) {
                            rig::address(port)
                        } else {
                            home
                        };
                        let at = now + dice.roll(5_000_000_000) as u64;
                        self.way.push((at, to, from, bytes.clone()));
                    }
                }
                let size = bytes.len();
                if dice.is_hit(bent) {
                    bytes[dice.roll(size)] ^= 1 << dice.roll(8);
                }
                if dice.is_hit(cut) {
                    bytes.truncate(dice.roll(size));
                }
                if dice.is_hit(long) {
                    let more = dice.roll(1452 - size + 1);
                    bytes.extend(fill(dice, more));
                }
                now + 3_000_000
            }
        };
        if !bytes.is_empty() {
            self.way.push((at, to, home, bytes));
        }
    }
}
