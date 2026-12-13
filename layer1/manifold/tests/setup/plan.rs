use {
    dope_manifold::client::port::{Plan, error},
    dope_net::link::egress::{Config, Credit, Entries, Resident},
};

#[test]
fn combines_budgets() {
    use dope_core::driver::route::table::conn::Capacity;
    use dope_manifold::app::receive::limits::Budget;
    use o3::buffer::hold::limits::Bound;

    let budget = Budget::new(Bound::new(32), 0).max(Budget::new(Bound::new(0), 128));
    for (count, expected) in [(Capacity::fixed::<1>(), 128), (Capacity::fixed::<8>(), 256)] {
        assert_eq!(
            budget.capacity(count).expect("resident budget").into_raw(),
            expected
        );
    }
}

#[test]
fn admits_port_shape() {
    let outside = u32::MAX as usize;
    for actual in [0, outside] {
        assert_eq!(
            Plan::<()>::new(actual, Config::DEFAULT).err(),
            Some(error::Plan::Lanes {
                actual,
                minimum: 1,
                maximum: outside - 1,
            })
        );
    }
    let empty = Config::shared(Credit::new(Entries::new(0), Resident::new(1)));
    assert_eq!(
        Plan::<()>::new(1, empty).err(),
        Some(error::Plan::Entries {
            actual: 0,
            minimum: 1,
        })
    );
    assert!(Plan::<()>::new(1, Config::DEFAULT).is_ok());
}
