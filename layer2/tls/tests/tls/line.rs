use crate::peer;
use dope::wake;
use dope_manifold::io;

struct Crowd<'d> {
    bell: &'d wake::Bell,
    pair: peer::Pair,
    host: crate::Host<'d>,
    rows: Vec<Option<crate::Accept<'d>>>,
    tick: u64,
}

impl<'d> Crowd<'d> {
    fn new(bell: &'d wake::Bell, line: &'d dope_tls::Line<'d>) -> Self {
        let pair = peer::Pair::aes();
        let host = pair.host(Some(line));
        Self {
            bell,
            pair,
            host,
            rows: Vec::new(),
            tick: 1,
        }
    }

    fn run(&mut self, at: usize) -> io::Step {
        let row = self.rows[at].as_mut().expect("row");
        row.wire.now = dope_test::Clock::at(self.tick);
        let left = row.wire.input.left().len();
        let step = row.step(&mut self.host);
        if step == io::Step::Wait {
            assert_eq!(row.wire.input.left().len(), left);
        }
        assert_eq!(row.wire.output.end > 0, step == io::Step::Read);
        assert!(matches!(step, io::Step::Read | io::Step::Wait), "{step:?}");
        step
    }

    fn come(&mut self) -> io::Step {
        let at = self.rows.len();
        let mut row = crate::Accept::new(
            &mut self.host,
            self.bell.wake(at as u32),
            8192,
            crate::Plan::new(0),
        );
        row.wire.input.land(&peer::send(&mut self.pair.peer(false)));
        self.rows.push(Some(row));
        self.run(at)
    }

    fn woken(&mut self) -> Vec<usize> {
        let woken: Vec<_> = (0..self.rows.len())
            .filter(|&at| dope_test::Ear(self.bell).is_rung(at as u32))
            .collect();
        for &at in &woken {
            dope_test::Ear(self.bell).hush(at as u32);
        }
        woken
            .into_iter()
            .filter(|&at| self.run(at) == io::Step::Read)
            .collect()
    }

    fn leave(&mut self, at: usize) {
        use dope_manifold::io::{Cause, Protocol};
        let row = self.rows[at].take().expect("row");
        row.tls.end(&mut self.host, Cause::Peer);
    }
}

#[test]
fn crowd() {
    let bell = wake::Bell::new().expect("bell");
    let line = dope_tls::Line::new();
    let mut crowd = Crowd::new(&bell, &line);
    for at in 0..100 {
        assert_eq!(crowd.come() == io::Step::Read, at == 0);
    }
    assert_eq!(crowd.woken(), []);
    let mut served = Vec::new();
    while !bell.is_empty() {
        crowd.tick += 1;
        let one = crowd.woken();
        assert_eq!(one.len(), 1);
        served.extend(one);
    }
    let wanted: Vec<_> = (1..=92).rev().chain(93..100).collect();
    assert_eq!(served, wanted);
}

#[test]
fn flood() {
    let bell = wake::Bell::new().expect("bell");
    let line = dope_tls::Line::new();
    let mut crowd = Crowd::new(&bell, &line);
    for _ in 0..100 {
        crowd.come();
    }
    for _ in 0..50 {
        crowd.tick += 1;
        crowd.come();
        let one = crowd.woken();
        assert_eq!(one, [crowd.rows.len() - 8]);
    }
}

#[test]
fn leaves() {
    let bell = wake::Bell::new().expect("bell");
    let line = dope_tls::Line::new();
    let mut crowd = Crowd::new(&bell, &line);
    for _ in 0..12 {
        crowd.come();
    }
    crowd.woken();
    dope_test::Ear(crowd.bell).hush(4);
    crowd.leave(4);
    crowd.tick += 1;
    assert_eq!(crowd.woken(), [3]);
    crowd.leave(11);
    crowd.tick += 1;
    assert_eq!(crowd.woken(), [1]);
}

#[test]
fn alone() {
    let bell = wake::Bell::new().expect("bell");
    let line = dope_tls::Line::new();
    let pair = peer::Pair::aes();
    let mut host = pair.host(Some(&line));
    let mut row = crate::Accept::new(&mut host, bell.wake(0), 8192, crate::Plan::new(0));
    let mut conn = pair.peer(false);
    row.wire.input.land(&peer::send(&mut conn));
    assert_eq!(row.step(&mut host), io::Step::Read);
    peer::read(&mut conn, &row.wire.output.send(8192));
    row.wire.input.land(&peer::send(&mut conn));
    row.wire.now = dope_test::Clock::at(0);
    assert_eq!(row.step(&mut host), io::Step::Rest);
    assert!(row.plan.seen.ready && bell.is_empty());
}

fn split(hello: &[u8], size: usize) -> Vec<u8> {
    let mut out = Vec::new();
    for part in hello[5..].chunks(size) {
        out.extend([22, 3, 1]);
        out.extend((part.len() as u16).to_be_bytes());
        out.extend(part);
    }
    out
}

#[test]
fn pieces() {
    let bell = wake::Bell::new().expect("bell");
    let line = dope_tls::Line::new();
    let pair = peer::Pair::aes();
    let mut host = pair.host(Some(&line));
    for size in [1, 2, 3, 4, 5, 100, 1000] {
        let mut row = crate::Accept::new(&mut host, bell.wake(0), 8192, crate::Plan::new(0));
        let mut conn = pair.peer(false);
        let hello = split(&peer::send(&mut conn), size);
        for bytes in hello.chunks(7) {
            row.wire.input.land(bytes);
            row.step(&mut host);
        }
        if size >= 4 {
            assert!(bell.is_empty(), "{size}");
        }
        while row.wire.output.end == 0 {
            row.step(&mut host);
        }
        peer::read(&mut conn, &row.wire.output.send(8192));
        assert!(conn.wants_write());
        while bell.next().is_ok() {}
    }
}

#[test]
fn second() {
    use rustls::crypto::aws_lc_rs::cipher_suite::{
        TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256, TLS13_AES_128_GCM_SHA256,
    };
    let bell = wake::Bell::new().expect("bell");
    for suite in [
        TLS13_AES_128_GCM_SHA256,
        TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256,
    ] {
        let line = dope_tls::Line::new();
        let pair = peer::Pair::new(suite, None);
        let mut host = pair.host(Some(&line));
        let mut row = crate::Accept::new(&mut host, bell.wake(0), 8192, crate::Plan::new(0));
        let mut conn = pair.peer(false);
        row.wire.input.land(&peer::send(&mut conn));
        assert_eq!(row.step(&mut host), io::Step::Read);
        peer::read(&mut conn, &row.wire.output.send(8192));
        row.wire.input.land(&peer::send(&mut conn));
        row.wire.now = dope_test::Clock::at(row.wire.now.ns() - 1);
        assert_ne!(row.step(&mut host), io::Step::Wait);
        assert!(row.plan.seen.ready && bell.is_empty());
    }
}
