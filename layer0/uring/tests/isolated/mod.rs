use dope_test::harness::scenario::process::Child;

mod expiry;
mod restore;

#[test]
fn signal_restore() {
    Child::try_main::<restore::Policy>("isolated::signal_restore").expect("isolated process");
}

#[test]
fn expiry_kills_owner() {
    if Child::try_watchdog("isolated::expiry_kills_owner").expect("watchdog") {
        expiry::run();
    }
}
