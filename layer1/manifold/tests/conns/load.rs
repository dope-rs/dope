use crate::common;
use dope::queue;
use dope_manifold::{conn, io};
use dope_sys::ring;
use dope_test::play;
use std::{cell, marker, rc};

pub(super) const HEAD: [u8; 40] = [0xa5; 40];
pub(super) const MB: usize = 1 << 20;
const SIZE: usize = 1000;
pub(super) const DEPTH: [ring::Depth; 2] =
    [ring::Depth::fixed::<128>(), ring::Depth::fixed::<256>()];

#[derive(Default)]
struct Log {
    data: Box<[u8]>,
    clones: cell::Cell<u32>,
    drops: cell::Cell<u32>,
    addr: cell::Cell<usize>,
}

struct Body(rc::Rc<Log>, bool);

impl Default for Body {
    fn default() -> Self {
        let log = Log {
            data: (0..MB).map(|n| (n % 251) as u8).collect(),
            ..Log::default()
        };
        Self(rc::Rc::new(log), false)
    }
}

impl Clone for Body {
    fn clone(&self) -> Self {
        self.0.clones.update(|n| n + 1);
        Self(self.0.clone(), true)
    }
}

impl Drop for Body {
    fn drop(&mut self) {
        if self.1 {
            self.0.drops.update(|n| n + 1);
        }
    }
}

impl AsRef<[u8]> for Body {
    fn as_ref(&self) -> &[u8] {
        if self.1 {
            self.0.addr.set(self.0.data.as_ptr().addr());
        }
        &self.0.data
    }
}

pub(super) trait Load: Clone + AsRef<[u8]> {
    /// a clone that is not counted
    fn same(&self) -> Self {
        self.clone()
    }
}

impl Load for &'static [u8] {}
impl Load for rc::Rc<[u8]> {}

impl Load for Body {
    fn same(&self) -> Self {
        Self(self.0.clone(), false)
    }
}

#[derive(Clone, Copy, Default, PartialEq)]
enum Reply {
    #[default]
    File,
    Twice,
    After,
    Frames,
    Fin,
    Empty,
    Read,
}

#[derive(Default)]
pub(super) struct Book<L> {
    pub(super) load: L,
    reply: Reply,
    seen: Vec<u8>,
    ends: Vec<io::Cause<queue::Full>>,
}

pub(super) struct File<L, const BOTH: bool> {
    offset: usize,
    sent: bool,
    kind: marker::PhantomData<L>,
}

impl<'d, L: Load + 'd, const BOTH: bool> io::Protocol<'d> for File<L, BOTH> {
    type Host = common::Host<Book<L>>;
    type Hold = ();
    type Work = ();
    type Error = queue::Full;
    type Load = L;
    const RX: usize = 16;
    const TX: usize = SIZE;
    const DUPLEX: bool = BOTH;
    const FIRST: bool = true;

    fn open(_: &mut Self::Host, _: &mut (), _: io::Origin) -> Self {
        Self {
            offset: 0,
            sent: false,
            kind: marker::PhantomData,
        }
    }

    fn end(self, host: &mut Self::Host, cause: io::Cause<queue::Full>) {
        host.0.ends.push(cause);
    }

    fn turn<'w, O: io::Out<'w, L>>(
        &mut self,
        io::Turn { io: wire, host, .. }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, queue::Full> {
        use dope_manifold::io::{Step, Text};
        use o3::data::bytes::Rest;
        let book = &mut host.0;
        let load = &book.load;
        if book.reply == Reply::Read {
            if wire.seen.ended {
                wire.out.fin();
            }
            return Ok(Step::Read.into());
        }
        if self.sent {
            if book.reply == Reply::File && wire.seen.ended {
                return Ok(Step::Close.into());
            }
            let input = &mut wire.input;
            book.seen
                .extend_from_slice(input.take(input.bytes().len()).expect("input"));
            if book.reply == Reply::After {
                assert_eq!(wire.out.space().spare(), SIZE);
                let busy = wire.out.send(Text::Load(&mut load.same().into()));
                assert_eq!(busy, Err(Step::Room));
                wire.out.space().put(b"after")?;
                return Ok(Step::Wait.into());
            }
            assert_eq!(wire.out.space().spare(), 0);
            assert_eq!(wire.out.space().put(b"x"), Err(queue::Full));
            assert_eq!(wire.out.tide().full(), Step::Stuck);
            let sent = wire.out.send(Text::Load(&mut load.same().into()));
            assert_eq!(sent, Err(Step::Stuck));
            wire.out.fin();
            return Ok(if wire.seen.ended {
                Step::Close.into()
            } else if book.seen.len() == 2 {
                Step::Rest.into()
            } else {
                Step::Read.into()
            });
        }
        if matches!(book.reply, Reply::Fin | Reply::Empty) {
            if book.reply == Reply::Fin {
                wire.out.space().put(&HEAD)?;
            }
            wire.out.fin();
            wire.out.fin();
            self.sent = true;
            return Ok(Step::Read.into());
        }
        let len = load.as_ref().len();
        if self.offset == 0 && book.reply != Reply::Frames {
            let mut rest = Rest::from(load.same());
            rest.take(len);
            assert_eq!(wire.out.send(Text::Load(&mut rest)), Ok(()));
            wire.out.space().put(&HEAD)?;
        }
        let twice = book.reply == Reply::Twice;
        let end = if twice { 2 * len - 7 } else { len };
        while self.offset < end {
            let at = if self.offset >= len {
                self.offset - len + 7
            } else {
                self.offset
            };
            let mut rest = Rest::from(load.same());
            rest.take(at);
            let said = wire.out.send(Text::Load(&mut rest));
            self.offset += len - at - rest.as_ref().len();
            if let Err(step) = said {
                assert_eq!(step, Step::Room);
                return Ok(step.into());
            }
            assert_eq!(rest.as_ref().len(), 0);
            if twice && self.offset == len {
                assert_eq!(wire.out.space().spare(), 0);
                assert_eq!(wire.out.space().put(b"x"), Err(queue::Full));
                assert_eq!(wire.out.tide().full(), Step::Room);
            }
        }
        self.sent = true;
        Ok(Step::Read.into())
    }
}

type Send = File<Body, true>;
type Own = common::Own<Send, true>;
type Pick = common::Pick<Send, 1, 1>;

fn run<K, P>(copies: u32, test: impl FnOnce(&mut common::Game<'_, '_, K>))
where
    K: for<'d> conn::Kind<'d, Protocol = P, Door = conn::Listen<'d, common::Gauge, 1>>,
    P: for<'d> io::Protocol<'d, Host = common::Host<Book<Body>>, Hold = ()>,
{
    let mut log = None;
    common::run::<K, P>(1, DEPTH, |t| {
        log = Some(t.lab.work.host.0.load.0.clone());
        test(t);
    });
    let log = log.expect("body");
    assert_eq!(log.clones.get(), copies);
    assert_eq!(log.drops.get(), copies);
}

fn read(slot: play::Slot<'_>, most: usize) -> Vec<u8> {
    let got = slot.got();
    if got.is_empty() && slot.is_flying(play::What::Send) {
        return slot.sent(most);
    }
    got
}

fn first<'d, K: conn::Kind<'d, Protocol = Send>>(
    t: &mut common::Game<'_, 'd, K>,
    limit: usize,
) -> (Vec<u8>, rc::Rc<Log>) {
    t.peer(0).space(Some(limit));
    t.peer(0).come(None);
    t.lab.enter();
    // land only the accept before the first short send can come home
    use dope_manifold::worker::Kinds as _;
    let now = t.lab.now;
    let w = &mut t.lab.work;
    use dope_test::alloc::Span;
    let span = Span::begin();
    w.kinds
        .land(&mut w.ring.batch().most(1), now, &mut w.host, w.bell);
    let made = span.finish().allocs;
    w.kinds.admit(now, &mut w.host, w.ring, w.bell);
    t.lab.enter();
    let log = t.lab.work.host.0.load.0.clone();
    assert_eq!(log.addr.get(), log.data.as_ptr().addr());
    assert_eq!(log.clones.get(), 1);
    let pick = t.peer(0).is_flying(play::What::Pick);
    // the next seat; for a long answer the first road of a worker as well
    assert_eq!(made, 1 + 3 * usize::from(pick));
    let got = read(t.peer(0), limit);
    let head = HEAD.len().min(limit);
    assert_eq!(&got[..head], &HEAD[..head]);
    if limit < MB {
        assert_eq!(got.len(), limit);
        use crate::pick::count;
        let made = count(&mut t.lab);
        let left = usize::from(pick) * (1 + usize::from(limit < HEAD.len()));
        assert_eq!(made.allocs, left);
        assert_eq!(log.drops.get(), 0);
    } else {
        t.lab.pass();
    }
    (got, log)
}

fn body(got: &[u8], log: &Log) {
    assert!(got[HEAD.len()..] == *log.data);
}

#[test]
fn whole() {
    fn check<K: for<'d> conn::Kind<'d, Protocol = Send>>(t: &mut common::Game<'_, '_, K>) {
        let (got, log) = first(t, usize::MAX);
        let ops = t.lab.net.log();
        let sends = ops
            .iter()
            .filter(|op| matches!(op, play::What::Now | play::What::Send));
        assert_eq!(sends.count(), 1);
        common::tick(&mut t.lab, 1);
        body(&got, &log);
    }
    run::<Own, _>(1, check);
    run::<Pick, _>(1, check);
}

#[test]
fn load() {
    fn check<K: for<'d> conn::Kind<'d, Protocol = Send>>(t: &mut common::Game<'_, '_, K>) {
        t.lab.work.host.0.reply = Reply::After;
        let (mut got, log) = first(t, 100);
        t.peer(0).bytes(b"x");
        common::tick(&mut t.lab, 1);
        got.extend(t.peer(0).sent(MB + HEAD.len()));
        common::tick(&mut t.lab, 2);
        assert_eq!(log.drops.get(), 1);
        assert_eq!(t.peer(0).sent(SIZE), b"after");
        common::tick(&mut t.lab, 3);
        body(&got, &log);
    }
    run::<Own, _>(1, check);
    run::<Pick, _>(1, check);
}

#[test]
fn head() {
    fn check<K: for<'d> conn::Kind<'d, Protocol = Send>>(t: &mut common::Game<'_, '_, K>) {
        let (mut got, log) = first(t, 10);
        if t.peer(0).is_flying(play::What::Pick) {
            let tail = t.peer(0).sent(MB);
            assert_eq!(tail, HEAD[10..]);
            got.extend(tail);
            common::tick(&mut t.lab, 1);
        }
        got.extend(t.peer(0).sent(MB + HEAD.len()));
        common::tick(&mut t.lab, 2);
        assert_eq!(log.drops.get(), 1);
        body(&got, &log);
    }
    run::<Own, _>(1, check);
    run::<Pick, _>(1, check);
}

#[test]
fn more() {
    fn check<K: for<'d> conn::Kind<'d, Protocol = Send>>(t: &mut common::Game<'_, '_, K>) {
        t.lab.work.host.0.reply = Reply::Twice;
        let (got, log) = first(t, usize::MAX);
        assert_eq!(log.clones.get(), 2);
        let tail = read(t.peer(0), MB);
        t.lab.pass();
        assert!(tail == log.data[7..]);
        body(&got, &log);
    }
    run::<Own, _>(2, check);
    run::<Pick, _>(2, check);
}

#[test]
fn slow() {
    fn check<'d, K: conn::Kind<'d, Protocol = Send>>(t: &mut common::Game<'_, 'd, K>, rate: usize) {
        let (_, log) = first(t, HEAD.len());
        for sec in 1..=31 {
            assert_eq!(t.peer(0).sent(rate), log.data[(sec - 1) * rate..sec * rate]);
            common::tick(&mut t.lab, sec as u64 * 1000);
            if rate == 50 && sec == 10 {
                assert_eq!(t.lab.work.host.0.ends, [io::Cause::Late]);
                t.lab.calm();
                return;
            }
            assert!(t.peer(0).is_flying(play::What::Send));
        }
        assert!(t.lab.work.host.0.ends.is_empty());
        t.peer(0).fail(play::What::Send, libc::ECONNRESET);
        t.lab.pass();
    }
    for rate in [100, 50] {
        run::<Own, _>(1, |t| check(t, rate));
        run::<Pick, _>(1, |t| check(t, rate));
    }
}

#[test]
fn drop() {
    fn check<'d, K: conn::Kind<'d, Protocol = Send>>(t: &mut common::Game<'_, 'd, K>, late: bool) {
        let (_, log) = first(t, HEAD.len());
        if late {
            t.lab.net.late();
            common::tick(&mut t.lab, 10_000);
            let ops = t.lab.net.log();
            assert!(ops.ends_with(&[play::What::Reset, play::What::End]));
            assert!(t.peer(0).peek(play::What::Send).expect("late").told);
            assert_eq!(log.drops.get(), 0);
        }
        t.peer(0).fail(play::What::Send, libc::ECONNRESET);
        common::tick(&mut t.lab, 10_001);
        assert_eq!(log.drops.get(), 1);
    }
    for late in [true, false] {
        run::<Own, _>(1, |t| check(t, late));
        run::<Pick, _>(1, |t| check(t, late));
    }
}

#[test]
fn fin() {
    fn check<'d, K: conn::Kind<'d, Protocol = File<Body, B>>, const B: bool>(
        t: &mut common::Game<'_, 'd, K>,
        reply: Reply,
        fail: bool,
    ) {
        let empty = reply == Reply::Empty;

        t.lab.work.host.0.reply = reply;
        t.peer(0).space(Some(10));
        if empty {
            t.lab.net.late();
        }
        t.open();
        t.lab.time(1);
        if reply == Reply::Read {
            t.peer(0).bytes(b"");
            t.lab.pass();
            assert_eq!(t.asked()[2..], [play::What::Close]);
            assert_eq!(t.lab.work.host.0.ends, [io::Cause::Peer]);
            assert!(t.peer(0).is_flying(play::What::Accept));
            return;
        }
        if fail {
            use std::num::NonZeroI32;
            t.peer(0).fail(play::What::Shut, libc::ECONNRESET);
            t.lab.pass();
            let ends = &t.lab.work.host.0.ends;
            assert!(
                matches!(ends[..], [io::Cause::Native(code)] if NonZeroI32::from(code).get() == libc::ECONNRESET)
            );
            return;
        }
        if !empty {
            t.lab.time(0);
            assert!(!t.lab.net.log().contains(&play::What::Shut));
            let mut got = read(t.peer(0), 10);
            assert_eq!(got, HEAD[..10]);
            t.lab.pass();
            assert!(!t.lab.net.log().contains(&play::What::Shut));
            got.extend(t.peer(0).sent(SIZE));
            assert_eq!(got, HEAD);
            t.lab.pass();
        }
        assert!(t.lab.net.log().contains(&play::What::Shut));
        if B {
            for piece in [b"a", b"b", b"c"] {
                t.peer(0).bytes(piece);
                common::tick(&mut t.lab, 1);
                t.lab.pass();
            }
        }
        t.peer(0).bytes(b"");
        common::tick(&mut t.lab, 2);
        if empty {
            assert!(!t.lab.net.log().contains(&play::What::Close));
            t.peer(0).done(play::What::Shut);
        }
        common::tick(&mut t.lab, 3);
        let log = t.lab.net.log();
        assert_eq!(log.iter().filter(|&&op| op == play::What::Shut).count(), 1);
        assert!(t.peer(0).is_flying(play::What::Accept));
        if B {
            assert_eq!(t.lab.work.host.0.seen, b"abc");
        } else {
            assert_eq!(t.lab.work.host.0.ends, [io::Cause::Done]);
        }
    }
    for (reply, fail) in [
        (Reply::Fin, false),
        (Reply::Empty, false),
        (Reply::Empty, true),
        (Reply::Read, false),
    ] {
        run::<Own, _>(0, |t| check(t, reply, fail));
        run::<Pick, _>(0, |t| check(t, reply, fail));
    }
    type Half = File<Body, false>;
    run::<common::Own<Half, true>, _>(0, |t| check(t, Reply::Fin, false));
    run::<common::Pick<Half, 1, 1>, _>(0, |t| check(t, Reply::Fin, false));
}

#[test]
fn seal() {
    use crate::wrap::layers;
    type Tls = layers::Tls<Send>;
    fn check<K: for<'d> conn::Kind<'d, Protocol = Tls>>(t: &mut common::Game<'_, '_, K>) {
        t.lab.work.host.0.reply = Reply::Frames;
        t.open();
        let mut got = Vec::new();
        for _ in 0..2000 {
            let piece = read(t.peer(0), SIZE + 2);
            if piece.is_empty() {
                break;
            }
            got.extend(piece);
            t.lab.pass();
        }
        use crate::wrap::layers::plain;
        assert!(plain(&got) == *t.lab.work.host.0.load.0.data);
    }
    run::<common::Own<Tls, true>, _>(0, check);
    run::<common::Pick<Tls, 1, 1>, _>(0, check);
}
