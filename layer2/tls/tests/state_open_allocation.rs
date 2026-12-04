use rustls::{ClientConnection, pki_types::ServerName};
use std::sync::Arc;

use dope::core::driver::route::KeyTag;
use dope::manifold::network::wire::domain::{Bootstrap as _, Limits};
use dope::manifold::network::wire::open::Runtime as _;
use dope::manifold::network::wire::send::Store as _;
use dope_test::alloc::Tracker;
use dope_tls::{
    Error,
    config::keys::Identity,
    tls::{Tls, endpoint},
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn alpn_allocation_retries() {
    let sessions = endpoint::Sessions::<ClientConnection>::try_new(1).expect("one session slot");
    let mut native = Identity::client([7; 32]).expect("client configuration");
    native.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    let config = endpoint::Config::from((
        Arc::new(native),
        ServerName::try_from(String::from("example.com")).expect("owned server name"),
    ));
    let mut runtime = Tls::<ClientConnection>::try_runtime::<KeyTag<0>>(
        Limits::fixed::<1, 0, 0, { 64 * 1024 }>(),
        config.bind(&sessions),
    )
    .expect("endpoint runtime");

    for allows in 0..3 {
        let (result, activity) =
            Tracker::activity(|| Tracker::fail_after(allows, || runtime.try_open()));
        let cause = match result {
            Err(cause) => Some(cause),
            Ok(_) => None,
        }
        .expect("ALPN allocation must fail before opening TLS");
        assert!(matches!(
            cause.into_cause(),
            Error::Allocation(o3::alloc::Error::Exhausted)
        ));
        assert_eq!(
            (activity.allocations, activity.deallocations),
            (allows, allows)
        );
        assert_eq!(activity.allocated_bytes, activity.deallocated_bytes);
    }

    let parts = match runtime.try_open() {
        Ok(parts) => parts,
        Err(_) => None,
    }
    .expect("retry must reuse the session and send slots");
    assert!(!parts.1.as_slice().is_empty());
}
