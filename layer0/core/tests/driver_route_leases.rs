pub mod common;

use common::{DATAGRAM, LOCALHOST, rt::profile};
use dope_core::{
    driver::{
        result::poll::Commit,
        route::{FrameworkTag, Tag, kind::Any},
        schedule, settings,
    },
    io::socket::install::Install,
};
use dope_test::{alloc::Tracker, harness::Executor, reclaim::Reports};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn defers_maintenance() {
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>().with_files(
        settings::FileSlots::fixed::<0, { schedule::LIMIT as u32 + 1 }>(),
    );
    let mut reports = Reports::<_>::new(config, [<FrameworkTag<Any> as Tag>::ROUTE]);
    Executor((), config)
        .try_run(&mut reports, |core, _: &mut (), _| {
            let (_, driver, ctl) = core.split();
            {
                let sockets = (0..=schedule::LIMIT)
                    .map(|_| {
                        Install::bind_udp(driver.context(), LOCALHOST, DATAGRAM)
                            .map(|(socket, _)| socket)
                    })
                    .collect::<Result<Vec<_>, _>>()
                    .expect("datagram slots");
                assert_eq!(sockets.len(), schedule::LIMIT + 1);
            }
            {
                let mut turn = ctl.begin();
                for _ in 0..=schedule::LIMIT {
                    if turn.is_exhausted() {
                        break;
                    }
                    assert!(
                        matches!(driver.commit(turn.reactor()), Ok(Commit::Pending)),
                        "defer maintenance beyond its reactor share"
                    );
                }
                assert!(turn.is_exhausted());
                assert!(matches!(driver.commit(turn.reactor()), Ok(Commit::Pending)));
            }
            let mut turn = ctl.begin();
            assert!(
                matches!(driver.commit(turn.reactor()), Ok(Commit::Drained)),
                "commit remaining maintenance"
            );
        })
        .expect("native retirement");
    reports.assert_empty();
}
