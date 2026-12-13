use dope_test::harness::scenario::process::Child;

mod alarm;

#[test]
fn commits_interrupted() {
    Child::try_main::<alarm::Scenario>("isolated::commits_interrupted").expect("isolated process");
}
