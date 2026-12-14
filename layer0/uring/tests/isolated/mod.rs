use dope_test::harness::scenario::process::Child;

mod expiry;
mod restore;

#[test]
fn restore_mask() {
    Child::try_main::<restore::Policy>("isolated::restore_mask").expect("isolated process");
}

#[test]
fn kills_owner() {
    if Child::try_watchdog("isolated::kills_owner").expect("watchdog") {
        expiry::run();
    }
}
