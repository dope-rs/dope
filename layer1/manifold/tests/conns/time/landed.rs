use crate::common;
use dope::{queue, timer};
use dope_manifold::{conn, io};
use dope_sys::ring;

const DEPTH: [ring::Depth; 2] = [ring::Depth::fixed::<64>(); 2];

/// messages of two bytes; records when each landed and was read
struct Pair;

impl<'d> io::Protocol<'d> for Pair {
    type Host = common::Host<Vec<[timer::Tick; 2]>>;
    type Hold = ();
    type Work = ();
    type Load = &'d [u8];
    type Error = queue::Full;
    const RX: usize = 512;
    const TX: usize = 64;
    const DUPLEX: bool = false;
    const FIRST: bool = false;

    fn open(_: &mut Self::Host, (): &mut (), _: io::Origin) -> Self {
        Self
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn { host, io: wire, .. }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, queue::Full> {
        use dope_manifold::io::Step;
        let times = [wire.seen.landed.unwrap_or(wire.seen.now), wire.seen.now];
        if wire.input.take(2).is_none() {
            return Ok(Step::Read.into());
        }
        host.0.push(times);
        Ok(Step::Rest.into())
    }
}

/// 200 and a half messages land at once, more than one turn may take; the other half lands later
fn whole<K>()
where
    K: for<'d> conn::Kind<'d, Protocol = Pair, Door = conn::Listen<'d, common::Gauge, 1>>,
{
    common::run::<K, _>(1, DEPTH, |t| {
        t.open();
        t.lab.time(5);
        t.peer(0).bytes(&[7; 401]);
        t.lab.pass();
        for ms in 6..40 {
            common::tick(&mut t.lab, ms);
        }
        t.lab.time(50);
        t.peer(0).bytes(&[7]);
        t.lab.pass();
        let heard = &t.lab.work.host.0;
        let (last, heard) = heard.split_last().expect("messages");
        assert_eq!(*last, [dope_test::Clock::tick(50); 2]);
        assert_eq!(heard.len(), 200);
        assert!(
            heard
                .iter()
                .all(|[landed, _]| *landed == dope_test::Clock::tick(5))
        );
        assert_eq!(heard[0][1], dope_test::Clock::tick(5));
        assert!(heard[199][1] > dope_test::Clock::tick(5));
    });
}

#[test]
fn own() {
    use crate::common::Own;
    whole::<Own<Pair, true>>();
}

#[test]
fn pick() {
    whole::<common::Pick<Pair, 1, 1>>();
}

/// input joined to waiting bytes makes both report the later time
#[test]
fn joined() {
    common::run::<common::Pick<Pair, 1, 1>, _>(1, DEPTH, |t| {
        t.open();
        t.lab.time(5);
        t.peer(0).bytes(&[7; 100]);
        t.lab.pass();
        let read = t.lab.work.host.0.len();
        assert!(read < 50);
        t.lab.time(6);
        t.peer(0).bytes(&[7; 2]);
        for ms in 6..20 {
            common::tick(&mut t.lab, ms);
        }
        let (first, then) = t.lab.work.host.0.split_at(read);
        assert!(
            first
                .iter()
                .all(|[landed, _]| *landed == dope_test::Clock::tick(5))
        );
        assert_eq!(then.len(), 51 - read);
        assert!(
            then.iter()
                .all(|[landed, _]| *landed == dope_test::Clock::tick(6))
        );
    });
}
