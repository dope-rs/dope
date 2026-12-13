use dope_test::harness::scenario::process::Child;

mod watchdog;

#[test]
fn watchdog_kills_hang() {
    if Child::try_watchdog("isolated::watchdog_kills_hang").expect("watchdog") {
        watchdog::run();
    }
}
