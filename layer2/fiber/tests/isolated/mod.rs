use dope_test::harness::scenario::process::Child;

mod signal;

#[test]
fn reuse_signal() {
    Child::try_main::<signal::Scenario>("isolated::reuse_signal").expect("isolated process");
}
