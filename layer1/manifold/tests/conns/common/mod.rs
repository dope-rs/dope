mod game;
mod gauge;
mod host;
mod own;
mod pick;
mod rows;

pub(super) use game::Game;
pub(super) use gauge::Gauge;
pub(super) use host::Host;
pub(super) use own::Own;
pub(super) use pick::Pick;

use dope::limit;
use dope_manifold::{conn, io, keep, worker};
use dope_sys::ring;
use dope_test::play;

pub(super) fn tick<'d, T: worker::Kinds<'d, worker::Zero, Host: worker::Host>>(
    lab: &mut play::Lab<'_, 'd, T>,
    ms: u64,
) {
    lab.time(ms);
    lab.pass();
}

/// `rows` of a kind on a ring of `depth`, with a default host
pub(super) fn run<K, P>(
    rows: u32,
    depth: [ring::Depth; 2],
    test: impl for<'r, 'd> FnOnce(&mut Game<'r, 'd, K>),
) where
    K: for<'d> conn::Kind<'d, Protocol = P, Door = conn::Listen<'d, Gauge, 1>>,
    P: for<'d> io::Protocol<'d, Hold = (), Host: Default + worker::Host>,
{
    use dope_test::play::Enter;
    over::<Enter, K, P>(rows, depth, test);
}

/// the same, with the entries taken by a kernel thread or by the worker
pub(super) fn over<T: play::Taker, K, P>(
    rows: u32,
    depth: [ring::Depth; 2],
    test: impl for<'r, 'd> FnOnce(&mut Game<'r, 'd, K, T>),
) where
    K: for<'d> conn::Kind<'d, Protocol = P, Door = conn::Listen<'d, Gauge, 1>>,
    P: for<'d> io::Protocol<'d, Hold = (), Host: Default + worker::Host>,
{
    within::<T, K, P>((rows, 1 << 40), depth, test);
}

/// the same, of a worker that has no more than `pool` bytes to lend
pub(super) fn within<T: play::Taker, K, P>(
    (rows, pool): (u32, u64),
    depth: [ring::Depth; 2],
    test: impl for<'r, 'd> FnOnce(&mut Game<'r, 'd, K, T>),
) where
    K: for<'d> conn::Kind<'d, Protocol = P, Door = conn::Listen<'d, Gauge, 1>>,
    P: for<'d> io::Protocol<'d, Hold = (), Host: Default + worker::Host>,
{
    use dope_test::HOUSE;
    among::<T, K, P>((rows, pool, HOUSE), depth, test);
}

/// what a row and a seat take in a house that is made by hand
pub(super) const ROW: u32 = 10;
pub(super) const SEAT: u32 = 100;

/// a house that is full with so many rows, and has `seats` for them then
pub(super) const fn house(rows: u32, seats: u32) -> limit::House {
    let most = (rows * ROW) as u64;
    limit::House {
        rows,
        seats,
        size: most + (seats * SEAT) as u64,
        most,
        row: ROW,
        seat: SEAT,
    }
}

/// the same, in a house of its own
pub(super) fn among<T: play::Taker, K, P>(
    (rows, pool, house): (u32, u64, limit::House),
    depth: [ring::Depth; 2],
    test: impl for<'r, 'd> FnOnce(&mut Game<'r, 'd, K, T>),
) where
    K: for<'d> conn::Kind<'d, Protocol = P, Door = conn::Listen<'d, Gauge, 1>>,
    P: for<'d> io::Protocol<'d, Hold = (), Host: Default + worker::Host>,
{
    use crate::common::{game::FIRST, rows::Rows};
    use dope_manifold::conn::Rooms;
    use dope_sys::ring::Plan;
    use dope_test::{
        Stock as _,
        play::{Engine, Net},
    };
    use std::{marker::PhantomData, num::NonZeroU32};
    let [entries, returns] = depth;
    let count = NonZeroU32::new(rows).expect("rows");
    let plan = Plan {
        entries,
        returns,
        files: count.checked_add(FIRST).expect("files"),
    };
    let rooms = Rooms::new::<K>(count).expect("rooms");
    let net = Net::new();
    let rows = Rows::<K> {
        rooms,
        pool,
        house,
        kind: PhantomData,
    };
    rows.open::<Engine<T>, _>(&plan, |site| {
        use dope_manifold::worker::Worker;
        use dope_test::Clock;
        let gauge = Gauge::default();
        let port = site.ring.files(1).expect("port").at(0);
        let door = conn::Listen::new([(port, 256)], gauge.clone(), site.purse);
        let mut host = Default::default();
        let rooms = &mut site.store.rooms;
        let kinds = rooms.mount(site.bed, site.ring, door, &mut host);
        let work = Worker {
            ring: site.ring,
            bell: site.bell,
            kinds: kinds.expect("rows"),
            host,
        };
        let now = Clock::tick(0);
        let lab = play::Lab { work, net, now };
        let mut game = Game { lab, gauge };
        game.lab.pass();
        test(&mut game);
    });
}

/// makes a work as a row does; `Default` stands for a private type
pub(super) fn make<'d, H, W: keep::Keep<'d, H>>(host: &mut H) -> W {
    W::make(host, &mut Default::default())
}

/// a client without address or TLS
pub(super) const FROM: io::Origin<'static> = io::Origin {
    door: 0,
    peer: None,
    alpn: None,
    leaf: None,
};
