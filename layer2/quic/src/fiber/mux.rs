use crate::{
    endpoint,
    fiber::{self, detour, talk},
};
use dope::timer;
use dope_manifold::{conn, io, log, post};

pub(super) type Point<'d, I, O, L, const S: usize, const ROWS: u32> =
    endpoint::Endpoint<'d, talk::Talk<I, O, L>, S, ROWS>;

/// the endpoint, and what lies beside QUIC on its socket
pub(super) struct Mux<
    'd,
    I: fiber::Terms,
    O: fiber::Terms,
    L: log::Log,
    const S: usize,
    const ROWS: u32,
> {
    pub(super) point: Point<'d, I, O, L, S, ROWS>,
    /// its fibers can ring it
    pub(super) is_heard: bool,
}

impl<'d, I: fiber::Terms, O: fiber::Terms, L: log::Log, const S: usize, const ROWS: u32>
    Mux<'d, I, O, L, S, ROWS>
{
    /// calls that have begun, and those that nobody waits for any more
    fn calls<M: post::Post<'d>>(
        &mut self,
        (work, host): (&mut <Self as post::Courier<'d>>::Work, &mut talk::Host<L>),
        wire: &mut post::Wire<'d, M>,
    ) {
        let board = host.board.clone();
        for call in board.fresh() {
            let fiber::Target { path, name, caller } = call.target.clone();
            let target = endpoint::Target {
                path: (&path).into(),
                name,
                worker: None,
            };
            call.number.set(Some(self.point.dial(target, caller, None)));
        }
        for number in board.quits() {
            self.point.quit((&mut *work, &mut *host), wire, number);
        }
    }

    fn walk<M: post::Post<'d>>(
        &mut self,
        (work, host): (&mut <Self as post::Courier<'d>>::Work, &mut talk::Host<L>),
        wire: &mut post::Wire<'d, M>,
    ) -> Result<(), io::Step> {
        let board = host.board.clone();
        self.calls((&mut *work, &mut *host), wire);
        while let Some((from, mut bytes)) = board.given.next() {
            let packet = ((&from).into(), &mut bytes[..]);
            self.point.hear((&mut *work, &mut *host), wire, packet);
        }
        post::Courier::turn(&mut self.point, work, host, wire)
    }
}

impl<'d, I: fiber::Terms, O: fiber::Terms, L: log::Log, const S: usize, const ROWS: u32>
    post::Courier<'d> for Mux<'d, I, O, L, S, ROWS>
{
    type Host = talk::Host<L>;
    type Work = <Point<'d, I, O, L, S, ROWS> as post::Courier<'d>>::Work;
    const RX: usize = <Point<'d, I, O, L, S, ROWS> as post::Courier<'d>>::RX;
    const TX: usize = <Point<'d, I, O, L, S, ROWS> as post::Courier<'d>>::TX;
    const UNITS: u32 = <Point<'d, I, O, L, S, ROWS> as post::Courier<'d>>::UNITS;

    fn packet<M: post::Post<'d>>(
        &mut self,
        work: &mut Self::Work,
        host: &mut talk::Host<L>,
        packet: &mut post::Packet<'_, 'd>,
        wire: &mut post::Wire<'d, M>,
    ) -> Option<post::Way> {
        const QUIC: u8 = 0x40;
        let bytes = packet.bytes();
        if bytes.first().is_none_or(|first| *first < QUIC) {
            let bytes = bytes.to_vec();
            let come = &host.board.come;
            if come.others.put((packet.from.into_std(), bytes)).is_ok() {
                come.news.notify_waiters();
            }
            return None;
        }
        let board = host.board.clone();
        let mut own = detour::Roads::wrap(wire, &board);
        let way = self.point.packet(work, host, packet, &mut own);
        wire.units = own.units;
        way
    }

    fn turn<M: post::Post<'d>>(
        &mut self,
        work: &mut Self::Work,
        host: &mut talk::Host<L>,
        wire: &mut post::Wire<'d, M>,
    ) -> Result<(), io::Step> {
        let board = host.board.clone();
        board.bell.register(wire.wake());
        self.is_heard = true;
        for link in board.parting.take() {
            use crate::fiber::Over;
            link.end(Over::Local);
        }
        while let Some((to, bytes)) = board.go.next() {
            let _ = wire.out.space((&to).into()).put(&bytes);
        }
        let mut own = detour::Roads::wrap(wire, &board);
        let done = self.walk((work, host), &mut own);
        wire.units = own.units;
        done
    }

    fn due(&self, work: &Self::Work) -> timer::Due {
        if self.is_heard {
            self.point.due(work)
        } else {
            timer::Due::PAST
        }
    }

    fn ranks(&self) -> conn::Ranks<'d> {
        self.point.ranks()
    }

    fn refused(&mut self, work: &mut Self::Work, host: &mut talk::Host<L>, why: post::Refused<'_>) {
        self.point.refused(work, host, why);
    }
}
