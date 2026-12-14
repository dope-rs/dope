use dope_test::harness::scenario::process::Child;

mod alarm;

#[test]
fn commit_eintr() {
    Child::try_main::<alarm::Scenario>("isolated::commit_eintr").expect("isolated process");
}
