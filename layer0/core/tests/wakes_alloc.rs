use dope_test::alloc::Tracker;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn fanout_allocates_once() {
    use dope_core::driver::schedule::ready::wake::fanout::storage;

    let (created, build) = Tracker::counts(|| storage::Registry::<usize>::try_new(4));
    assert_eq!(build, [1, 0]);
    let registry = (created).expect("the measured fanout registry must allocate once");

    let ((), hot) = Tracker::counts(|| {
        let mut lease = storage::Lease::new();
        assert!(registry.try_keep(&mut lease, 1) == Ok(()));
        registry.publish();
        assert!(matches!(registry.step(), Some(storage::Step::Item(1))));
        assert!(registry.try_keep(&mut lease, 2) == Ok(()));
        registry.publish();
    });
    assert_eq!(hot, [0, 0]);
    let ((), release) = Tracker::counts(move || assert!(!registry.has_pending()));
    assert_eq!(release, [0, 1]);
}
