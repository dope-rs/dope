use crate::{
    common::{far, rfc, wire},
    stream::come,
};
use dope_quic::stream;

/// a frame from the peer, and the stream frames sent back
struct Step(rfc::Frame<'static>, Vec<rfc::Frame<'static>>);

struct Run {
    said: rfc::Params,
    steps: Vec<Step>,
}

/// stream frames, without ACKs, probes and grants
fn answers(peer: &far::Far) -> Vec<rfc::Frame<'_>> {
    use crate::common::far::frames;
    let mut all: Vec<_> = frames(peer).collect();
    all.retain(|f| {
        matches!(
            f,
            rfc::Frame::Stream { .. }
                | rfc::Frame::Blocked(_)
                | rfc::Frame::Reset { .. }
                | rfc::Frame::Stop { .. }
        )
    });
    all
}

impl wire::Play for Run {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::guest(self.said, 0);
        peer.meet::<3>(net);
        peer.ack(net);
        for (at, Step(says, want)) in self.steps.into_iter().enumerate() {
            come::tell(net, &mut peer, &[says]);
            assert_eq!(answers(&peer), want, "step {at}");
        }
        come::tell(net, &mut peer, &[rfc::Frame::Ping]);
        net.after(1000);
        peer.pass(net);
        assert_eq!(answers(&peer), []);
        assert_eq!(net.drive.work.host.closed, [""; 0]);
    }
}

fn play(said: rfc::Params, steps: impl Into<Vec<Step>>) {
    let steps = steps.into();
    wire::run(Run { said, steps }, Some(stream::Side::Client));
}

fn window(count: u64) -> rfc::Params {
    let mut said = far::params();
    said.stream = [count; 3];
    said
}

fn first() -> stream::Id {
    far::id(stream::Side::Client, stream::Dir::Bi, 0)
}

fn more(limit: u16) -> rfc::Frame<'static> {
    rfc::Frame::Max(rfc::Limit::Stream(first(), limit.into()))
}

fn all(limit: u32) -> rfc::Frame<'static> {
    rfc::Frame::Max(rfc::Limit::Data(limit.into()))
}

fn stuck(limit: u16) -> rfc::Frame<'static> {
    rfc::Frame::Blocked(rfc::Limit::Stream(first(), limit.into()))
}

fn short(limit: u32) -> rfc::Frame<'static> {
    rfc::Frame::Blocked(rfc::Limit::Data(limit.into()))
}

#[test]
fn fin() {
    let ask = || far::part(0, 0, b"abc", true);
    let front = far::part(0, 0, b"ab", false);
    play(
        window(2),
        [
            Step(ask(), vec![front, stuck(2)]),
            Step(more(3), vec![far::part(0, 2, b"c", true)]),
        ],
    );
    play(window(3), [Step(ask(), vec![ask()])]);
    play(
        window(3),
        [Step(
            far::part(0, 0, b"", true),
            vec![far::part(0, 0, b"", true)],
        )],
    );
}

#[test]
fn limit() {
    let front = far::part(0, 0, b"abcdefghij", false);
    play(
        window(10),
        [
            Step(
                far::part(0, 0, b"abcdefghijk", true),
                vec![front, stuck(10)],
            ),
            Step(more(10), vec![]),
            Step(more(9), vec![]),
            Step(all(1 << 21), vec![]),
            Step(more(11), vec![far::part(0, 10, b"k", true)]),
        ],
    );
}

#[test]
fn cut() {
    let (id, code) = (first(), 9u8.into());
    let size = 5u8.into();
    let front = far::part(0, 0, b"abcde", false);
    play(
        window(5),
        [
            Step(
                far::part(0, 0, b"abcdefghijklm", true),
                vec![front, stuck(5)],
            ),
            Step(
                rfc::Frame::Stop { id, code },
                vec![rfc::Frame::Reset { id, code, size }],
            ),
            Step(more(100), vec![]),
        ],
    );
}

struct None;
impl wire::Play for None {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::dial(net, 0);
        for index in 0..3 {
            let ask = rfc::Frame::Stream {
                id: far::id(stream::Side::Client, stream::Dir::Uni, index),
                offset: 0u8.into(),
                bytes: b"hello",
                fin: true,
            };
            come::tell(net, &mut peer, &[ask]);
            assert_eq!(answers(&peer), []);
            let limit = match index {
                1 => vec![5],
                _ => Vec::new(),
            };
            assert_eq!(counts(&peer, stream::Dir::Uni), limit, "{index}");
        }
        assert_eq!(net.drive.work.host.closed, [""; 0]);
    }
}

/// every MAX_STREAMS value sent for this direction
pub(super) fn counts(peer: &far::Far, dir: stream::Dir) -> Vec<u64> {
    use crate::stream::come::grants;
    let limits = grants(peer).into_iter();
    let limits = limits.filter_map(|limit| match limit {
        rfc::Limit::Streams(way, limit) if way == dir => Some(limit.get()),
        _ => Option::None,
    });
    limits.collect()
}

#[test]
fn none() {
    wire::run(None, Some(stream::Side::Client));
}

struct Credit;
impl wire::Play for Credit {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::stream::come::pour;
        let mut peer = far::dial(net, 0);
        assert_eq!(pour(net, &mut peer, 0, (0, 32_767)), []);
        assert_eq!(pour(net, &mut peer, 0, (32_767, 1)), [98_304]);
        assert_eq!(pour(net, &mut peer, 0, (32_768, 32_767)), []);
        assert_eq!(pour(net, &mut peer, 0, (65_535, 1)), [131_072]);
    }
}

/// two streams within their own limits, together over the connection's
struct Share(u32);
impl wire::Broad for Share {
    fn play(self, net: &mut wire::Wide<'_, '_, '_>) {
        use crate::stream::come::give;
        let mut peer = far::guest(far::params(), 0);
        peer.meet::<3>(net);
        peer.ack(net);
        net.drive.work.host.mode.reads = Some([].into());
        for index in 0..2 {
            for at in (0..16_384).step_by(1024) {
                let part = far::part(index, at, &[7; 1024], false);
                come::tell(net, &mut peer, &[part]);
            }
        }
        assert_eq!(net.drive.work.host.closed, [""; 0]);
        let last = far::part(2, 0, &[7; 1][..self.0 as usize], false);
        give(net, &mut peer, &[last]);
        let closed = &net.drive.work.host.closed;
        if self.0 == 0 {
            assert_eq!(*closed, [""; 0]);
        } else {
            use crate::stream::come::is_over;
            is_over(closed, &peer, "Flow", 3);
        }
    }
}

#[test]
fn share() {
    for more in [0, 1] {
        use crate::common::wire::broad;
        broad(Share(more), Some(stream::Side::Client));
    }
}

#[test]
fn credit() {
    let mut said = far::params();
    said.data = 0;
    let ask = || far::part(0, 0, b"0123456789", true);
    play(
        said,
        [
            Step(ask(), vec![short(0)]),
            Step(all(12), vec![ask()]),
            Step(all(9), vec![]),
            Step(
                far::part(1, 0, b"abcdef", true),
                vec![far::part(1, 0, b"ab", false), short(12)],
            ),
            Step(all(12), vec![]),
            Step(all(15), vec![far::part(1, 2, b"cde", false), short(15)]),
            Step(all(16), vec![far::part(1, 5, b"f", true)]),
        ],
    );
    wire::run(Credit, Some(stream::Side::Client));
}
