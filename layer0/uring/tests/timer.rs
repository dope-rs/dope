use o3::proof;

fn seconds<const COUNT: u64>() -> proof::range::Tenure {
    const {
        use std::time::Duration;
        proof::range::Tenure::try_new(Duration::from_secs(COUNT))
    }
    .expect("nonzero duration")
}

#[test]
fn range() {
    use dope_sys::time::Watchdog;
    let input = seconds::<{ u64::MAX }>();
    assert!(matches!(
        native::Watchdog::new(input),
        Err(Watchdog::Range { deadline }) if deadline == input
    ));
}

#[test]
fn handle() {
    let timer = native::Watchdog::new(seconds::<3600>()).expect("kernel watchdog creation");
    timer.refresh();
    timer.disarm();
    timer.refresh();
}
