use dope_test::harness::scenario::process::Child;

mod signal;

#[test]
fn generations() {
    Child::try_main::<signal::Scenario>("isolated::generations").expect("isolated process");
}
