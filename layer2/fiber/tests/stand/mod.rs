use dope::{queue, timer};
use dope_manifold::{conn, io, worker};
use dope_test::play;
use std::{cell, marker, num, pin, task};

mod log;

pub use log::Log;

pub const ZERO: timer::Tick = dope_test::Clock::tick(0);
pub const PAGE: usize = 512;
pub const SLOT: u32 = 2;

pub struct Host<'d, S>(pub dope_fiber::Gate<'d>, pub S);

impl<S> worker::Host for Host<'_, S> {
    type Log = ();
}

impl<'d, S> dope_fiber::Gated<'d> for Host<'d, S> {
    fn gate(&mut self) -> &mut dope_fiber::Gate<'d> {
        &mut self.0
    }
}

pub struct Kind<P, const R: u32>(marker::PhantomData<P>);

impl<P, const R: u32> io::Pace for Kind<P, R> {
    const IDLE: timer::Span = timer::Span::ms(250);
    const READ: timer::Span = timer::Span::ms(1000);
    const SEND: timer::Span = Self::READ;
    const WAIT: timer::Span = Self::READ;
    const SHUT: Option<timer::Span> = None;
    const UNITS: u32 = 64;
}

impl<'d, P, const R: u32> conn::Kind<'d> for Kind<P, R>
where
    P: io::Protocol<'d, Hold = (), Host: worker::Host>,
{
    type Protocol = P;
    type Intake = conn::Own<R>;
    type Pace = Self;
    type Door = conn::Listen<'d, (), 1>;
    const BESIDE: bool = false;
}

/// one row on the played kernel, its peer is at `SLOT`
pub type Row<'r, 'd, P> = play::Lab<'r, 'd, conn::Conns<'d, Kind<P, 1>, worker::Zero>>;

/// the row waits only for its peer
pub fn rest<'d, P>(row: &mut Row<'_, 'd, P>, now: timer::Tick)
where
    P: io::Protocol<'d, Hold = (), Host: worker::Host>,
{
    use dope_manifold::io::Pace;
    use dope_test::play::What;
    row.now = now;
    assert_eq!(row.pass(), now.after(Kind::<P, 1>::IDLE).rest(now));
    let peer = row.net.at(SLOT);
    assert!(peer.is_flying(What::Recv) && !peer.is_flying(What::Send));
}

/// a ring on the played kernel, with the store of a test
pub fn open<S: dope_test::Stock, T>(
    store: S,
    test: impl FnOnce(dope_test::Site<'_, '_, S, play::Engine>, play::Net) -> T,
) -> T {
    use dope_sys::ring::{Depth, Plan};
    let plan = Plan {
        entries: Depth::fixed::<16>(),
        returns: Depth::fixed::<32>(),
        files: num::NonZeroU32::new(8).expect("files"),
    };
    let net = play::Net::new();
    store.open::<play::Engine, _>(&plan, |site| test(site, net))
}

pub fn door<'d>(
    ring: &mut queue::Ring<'d, play::Engine>,
    purse: &'d conn::Purse,
) -> conn::Listen<'d, (), 1> {
    let port = ring.files(1).expect("port").at(0);
    conn::Listen::new([(port, 1)], (), purse)
}

struct Shop<P> {
    rooms: conn::Rooms,
    lease: dope_fiber::Lease,
    kind: marker::PhantomData<P>,
}

impl<P: for<'d> io::Protocol<'d, Hold = (), Host: worker::Host>> dope_test::Stock for Shop<P> {
    type Bed<'d>
        = conn::Bed<'d, Kind<P, 1>, worker::Zero>
    where
        Self: 'd;
}

pub fn run<P, S, T>(state: S, test: impl FnOnce(Row<'_, '_, P>) -> T) -> T
where
    P: for<'d> io::Protocol<'d, Hold = (), Host = Host<'d, S>>,
{
    let shop = Shop::<P> {
        rooms: conn::Rooms::new::<Kind<P, 1>>(num::NonZeroU32::MIN).expect("rooms"),
        lease: dope_fiber::Lease::take().expect("lease"),
        kind: marker::PhantomData,
    };
    open(shop, |site, net| {
        use dope_manifold::worker::Worker;
        let dope_test::Site {
            ring,
            bell,
            purse,
            store,
            bed,
            ..
        } = site;
        let mut host = Host(dope_fiber::Gate::open(&mut store.lease), state);
        let door = door(ring, purse);
        let kinds = store.rooms.mount(bed, ring, door, &mut host).expect("rows");
        let work = Worker {
            ring,
            bell,
            kinds,
            host,
        };
        let mut row = Row {
            work,
            net,
            now: ZERO,
        };
        row.pass();
        row.net.at(SLOT).come(None);
        test(row)
    })
}

/// a test for one turn, and its result
pub struct Play<F, T> {
    test: Option<F>,
    out: Option<(T, timer::Due)>,
}

pub struct Once<F, T>(marker::PhantomData<(F, T)>);

impl<'d, T, F: FnOnce(&mut dope_fiber::Turn<'_>) -> T> io::Protocol<'d> for Once<F, T> {
    type Host = Host<'d, Play<F, T>>;
    type Hold = ();
    type Work = ();
    type Load = &'d [u8];
    type Error = ();
    const RX: usize = PAGE;
    const TX: usize = PAGE;
    const DUPLEX: bool = false;
    const FIRST: bool = true;

    fn open(_: &mut Self::Host, _: &mut (), _: io::Origin) -> Self {
        Self(marker::PhantomData)
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn {
            host: Host(gate, play),
            io,
            ..
        }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, ()> {
        use dope_manifold::io::Step;
        if let Some(test) = play.test.take() {
            use dope_fiber::{Lent, ask::Asks as _};
            use dope_manifold::keep::Use;
            let (table, mut asks, mut used) = (<()>::table(&()), (), Use::Live);
            let (seen, lent) = Lent::on(io);
            let mut turn = dope_fiber::Turn::new(seen, lent, gate, (&table, &mut asks), &mut used);
            let out = test(&mut turn);
            let took = turn.io.input.at();
            play.out = Some((out, turn.rest().due));
            io.input.take((took - io.input.at()) as usize);
        }
        Ok(Step::Rest.into())
    }
}

/// one turn at `now`, with the time it wants the next one
pub fn due<T>(
    now: timer::Tick,
    test: impl FnOnce(&mut dope_fiber::Turn<'_>) -> T,
) -> (T, timer::Due) {
    let play = Play {
        test: Some(test),
        out: None,
    };
    run::<Once<_, _>, _, _>(play, |mut row| {
        row.now = now;
        row.pass();
        row.work.host.1.out.take().expect("turn")
    })
}

pub fn turn<T>(now: timer::Tick, test: impl FnOnce(&mut dope_fiber::Turn<'_>) -> T) -> T {
    due(now, test).0
}

pub fn timed<F: dope_fiber::Op>(
    op: pin::Pin<&mut F>,
    ms: u64,
) -> (task::Poll<F::Output>, timer::Due) {
    due(dope_test::Clock::tick(ms), |turn| op.poll(turn))
}

pub struct Count(pub u32);

impl dope_fiber::Op for Count {
    type Output = u64;

    fn poll(mut self: pin::Pin<&mut Self>, turn: &mut dope_fiber::Turn<'_>) -> task::Poll<u64> {
        if self.0 == 0 {
            task::Poll::Ready(turn.now().ns())
        } else {
            self.0 -= 1;
            task::Poll::Pending
        }
    }
}

/// counts its drops
pub struct Mark<'a>(pub &'a cell::Cell<u32>);

impl Drop for Mark<'_> {
    fn drop(&mut self) {
        self.0.set(self.0.get() + 1);
    }
}
