use dope::core::driver::route::KeyTag;
use dope::manifold::network::wire::domain::{Bootstrap as _, Limits};
use dope::manifold::network::wire::open::Runtime as _;
use dope_test::alloc::Tracker;
use dope_tls::{
    config::keys::Identity,
    tls::{Tls, endpoint},
};
use rustls::ServerConnection;
use std::sync::Arc;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn failed_binding_retries() {
    let pool = endpoint::Sessions::<ServerConnection>::try_new(1).expect("one session slot");
    let config = Arc::new(
        Identity::from_seed(&[11; 32])
            .expect("server identity")
            .server()
            .expect("server configuration"),
    );
    let bind = || {
        Tls::<ServerConnection>::try_runtime::<KeyTag<0>>(
            Limits::fixed::<1, 0, 0, { 64 * 1024 }>(),
            endpoint::Config::from(config.clone()).bind(&pool),
        )
    };
    let (result, activity) = Tracker::activity(|| Tracker::fail_after(2, bind));
    assert!(matches!(
        result,
        Err(dope::net::Resource::Queue(o3::alloc::Error::Exhausted))
    ));
    assert_eq!(activity.allocations, 2);
    assert_eq!(activity.deallocations, 2);
    assert_eq!(activity.allocated_bytes, activity.deallocated_bytes);

    let mut runtime = bind().expect("retry unbound storage");
    assert!(matches!(runtime.try_open(), Ok(Some(_))));
    drop(runtime);
    assert!(matches!(
        bind(),
        Err(dope::net::Resource::Binding(
            dope::net::BindingError::AlreadyBound
        ))
    ));
}
