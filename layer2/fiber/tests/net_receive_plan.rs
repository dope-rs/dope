use std::num::NonZero;

use dope::core::driver::{
    route::{SLOT_MASK, table::conn::Capacity},
    settings::claim::Needs,
};
use dope::manifold::network::wire::Identity;
use dope::net::tcp::Tcp;
use dope_fiber::net::{client, read, server};

#[test]
fn capacity_before_build() {
    let max = Capacity::try_from(SLOT_MASK as usize).expect("maximum route capacity");
    let listen = server::Plan::<Identity>::new(max, Identity);
    let dial = client::Plan::<Tcp, Identity>::new(max, Identity);
    assert!(Needs::from_tree(&listen).is_ok());
    assert!(Needs::from_tree(&dial).is_ok());
}

#[test]
fn reserve_each_connection() {
    let config = read::Config {
        slots: NonZero::<u32>::MIN,
        chunks: NonZero::<u32>::MIN,
        bytes: NonZero::<u32>::MIN,
    };
    assert!(
        client::Plan::<Tcp, Identity>::new(Capacity::fixed::<1>(), Identity)
            .with_receive(config)
            .is_ok()
    );
    let failure = server::Plan::<Identity>::new(Capacity::fixed::<2>(), Identity)
        .with_receive(config)
        .err()
        .expect("one reserved slot per connection");
    assert_eq!(failure.connections, Capacity::fixed::<2>());
    assert_eq!(failure.slots, NonZero::<u32>::MIN);
}
