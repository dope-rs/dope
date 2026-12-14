use dope_test::harness::scenario::process::Child;

mod watchdog;

#[test]
fn kills_hang() {
    if Child::try_watchdog("isolated::kills_hang").expect("watchdog") {
        watchdog::run();
    }
}
