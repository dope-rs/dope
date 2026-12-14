use crate::common::{DATAGRAM, LOCALHOST, UDP_CFG};
use dope_core::{
    driver::{result::poll::Commit, schedule, settings},
    io::socket::install::Install,
};
use dope_test::harness::Executor;

#[test]
fn defer_work() {
    let config = UDP_CFG.with_files(settings::FileSlots::fixed::<
        0,
        { schedule::LIMIT as u32 + 1 },
    >());
    Executor::audit(config, [crate::common::FRAMEWORK], |core, _: &mut (), _| {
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
    });
}
