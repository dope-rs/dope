use crate::common;
use dope::{queue, timer};
use dope_manifold::{conn, desk, io, post};
use dope_sys::socket::addr;
use std::collections;

pub(super) type Desk<'d, const R: u32> = desk::Desk<'d, Pool<R>>;

pub(super) struct Pool<const R: u32>;

impl<const R: u32> desk::Pool for Pool<R> {
    type Query = u8;
    type Reply = u8;
    type Fault = desk::Miss;
    type Pin = ();
    type Own = ();
    const DEPTH: usize = if R == 1 { 4 } else { 1 };
    const ENDLESS: bool = false;
    const MOST: u32 = 1;
    const UP: usize = 0;
    const RETRY: desk::Retry = desk::Retry::new(timer::Span::ms(1), timer::Span::ms(1000));
    const WARM: bool = false;
}

impl<const R: u32> io::Pace for Pool<R> {
    const READ: timer::Span = timer::Span::ms(1000);
    const WAIT: timer::Span = Self::READ;
    const SEND: timer::Span = Self::READ;
    const SHUT: Option<timer::Span> = None;
    const UNITS: u32 = if R == 1 { 16 } else { 8 };
}

pub(super) struct Link<'d, const R: u32>(collections::VecDeque<desk::Tag<'d, Pool<R>>>);

impl<'d, const R: u32> io::Protocol<'d> for Link<'d, R> {
    type Host = common::Host<'d, R>;
    type Hold = desk::Lane<'d, Pool<R>>;
    type Work = ();
    type Load = &'d [u8];
    type Error = queue::Full;
    const RX: usize = if R == 1 { 2 } else { 8 };
    const TX: usize = if R == 1 { 16 } else { 8 };
    const DUPLEX: bool = true;
    const FIRST: bool = true;

    fn open(_: &mut Self::Host, _: &mut Self::Hold, _: io::Origin) -> Self {
        Self(collections::VecDeque::new())
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn {
            host,
            hold,
            io: wire,
            ..
        }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, Self::Error> {
        use dope_manifold::desk::Next;
        let desk = &mut host.desk;
        while let Some(&reply) = wire.input.bytes().first() {
            let tag = self.0.pop_front().expect("query");
            if R == 1 {
                assert!(tag.open(desk).part(&mut wire.input, 1).is_ok());
            } else {
                wire.input.take(1).expect("reply");
            }
            tag.done(desk, reply);
        }
        while let Some(Next::Query(q)) = hold.pull(desk, wire.seen.wake()) {
            let (tag, query) = q.mark(usize::MAX);
            self.0.push_back(tag);
            let line = [query, b'\n'];
            let bytes = if R == 1 { &line[..] } else { &line[..1] };
            wire.out.space().put(bytes)?;
        }
        Ok(io::Step::Rest.into())
    }
}

impl<'d, const R: u32> desk::Carry<'d, Pool<R>> for Link<'d, R> {
    fn blame(_: io::Cause<&queue::Full>) -> desk::Miss {
        desk::Miss::Lost
    }
}

impl<'d, const R: u32> conn::Kind<'d> for Pool<R> {
    type Protocol = Link<'d, R>;
    type Intake = conn::Own<R>;
    type Pace = Self;
    type Door = desk::Dial<'d, Self>;
    const BESIDE: bool = true;
}

#[derive(Default)]
struct Ask {
    from: Option<addr::Internet>,
    asks: collections::VecDeque<(addr::Internet, u8)>,
}

impl<'d> post::Courier<'d> for Ask {
    type Host = common::Host<'d, 2>;
    type Work = desk::Wait<'d, Pool<2>>;
    const RX: usize = 1400;
    const TX: usize = 1400;
    const UNITS: u32 = 64;

    fn packet<M: post::Post<'d>>(
        &mut self,
        _: &mut Self::Work,
        _: &mut Self::Host,
        packet: &mut post::Packet<'_, 'd>,
        _: &mut post::Wire<'d, M>,
    ) -> Option<post::Way> {
        self.asks.push_back((packet.from, packet.bytes()[0]));
        None
    }

    fn turn<M: post::Post<'d>>(
        &mut self,
        work: &mut Self::Work,
        host: &mut Self::Host,
        wire: &mut post::Wire<'d, M>,
    ) -> Result<(), io::Step> {
        use dope_manifold::desk::Look;
        match work.look(&host.desk) {
            Look::Idle(idle) => {
                if let Some((from, query)) = self.asks.pop_front() {
                    self.from = Some(from);
                    idle.ask(&mut host.desk, wire.wake(), query);
                }
            }
            Look::Busy(_) => {}
            Look::Done(answer, busy) => {
                use dope::queue::Full;
                let mut space = wire.out.space(self.from.expect("asked"));
                let put = space.put(&[answer.expect("reply")]);
                put.map_err(|Full| io::Step::Room)?;
                busy.end();
            }
        }
        Ok(())
    }
}

#[test]
fn ask() {
    use crate::common::run;
    run::<_, 64, 2>(Ask::default(), 66, 16, |t| {
        t.work.host.aim();
        for i in 1..=3 {
            use crate::common::peer;
            t.net.mail(1).packet(Some(peer(i)), &[i as u8]);
            t.pass();
            if i == 1 {
                use dope_test::play::What;
                t.net.at(2).done(What::Connect);
            }
            t.pass();
            assert_eq!(t.net.at(2).sent(8), [i as u8]);
            t.pass();
            t.net.at(2).bytes(&[10 + i as u8]);
            t.pass();
            t.pass();
            let group = t.net.mail(1).batch(0, None);
            assert_eq!(group.to, peer(i));
            assert_eq!(group.packets[0].1, [10 + i as u8]);
        }
    });
}
