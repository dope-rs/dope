use rustls::{ClientConnection, ServerConnection};
use std::{mem::MaybeUninit, sync::Arc};

use dope::core::driver::route::KeyTag;
use dope::manifold::network::wire::domain::{Bootstrap as _, Limits, Reconfigure as _};
use dope::manifold::network::wire::open::{self, Runtime as _};
use dope::manifold::network::wire::send::{Availability, Store as _};
use dope_test::alloc::Tracker;
use dope_tls::{
    Error,
    config::{Ext as _, keys::Identity},
    roots::Ext as _,
    tls::{Tls, client::Plan, endpoint, output::sealed::Storage},
};
use o3::mem::slot;
use rustls::{ClientConfig, RootCertStore, pki_types::ServerName};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn webpki_roots_build() {
    let result = Tracker::fail_after(0, RootCertStore::try_webpki);
    assert!(matches!(result, Err(o3::alloc::Error::Exhausted)));

    let roots = RootCertStore::try_webpki().expect("bundled trust roots");
    assert_eq!(roots.roots, webpki_roots::TLS_SERVER_ROOTS);
    let config = ClientConfig::try_tls13()
        .expect("client builder")
        .with_root_certificates(roots)
        .with_no_client_auth();
    let client =
        rustls::ClientConnection::new(Arc::new(config), "example.com".try_into().expect("name"))
            .expect("client");
    assert!(client.is_handshaking());
}

#[test]
fn configs_stay_alive() -> Result<(), Error> {
    let key = Identity::from_seed(&[9; 32]).expect("server key");
    let mut config = Identity::client(key.public_key())?;
    config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    let native = Arc::new(config);
    let retained = Arc::downgrade(&native);
    let name = ServerName::try_from(String::from("localhost")).expect("owned server name");
    let original = Plan::from((native, name));
    let plan = original.clone();
    drop(original);

    let slots = endpoint::Sessions::<ClientConnection>::try_new(1).expect("session storage");
    let mut run = Tls::<ClientConnection>::try_runtime::<KeyTag<0>>(
        Limits::fixed::<1, 0, 0, { 64 * 1024 }>(),
        endpoint::Config::from(plan).bind(&slots),
    )
    .expect("endpoint runtime");
    for allows in 0..3 {
        let (result, activity) =
            Tracker::activity(|| Tracker::fail_after(allows, || run.try_open()));
        assert!(matches!(
            result.map_err(open::Error::into_cause),
            Err(Error::Allocation(o3::alloc::Error::Exhausted))
        ));
        assert_eq!(
            (activity.allocations, activity.deallocations),
            (allows, allows)
        );
        assert_eq!(activity.allocated_bytes, activity.deallocated_bytes);
    }
    let (client, send) = run
        .try_open()
        .map_err(open::Error::into_cause)?
        .expect("retry client");
    drop(run);
    assert!(!send.view().as_slice().is_empty());
    assert!(retained.upgrade().is_some());
    drop(client);
    assert!(retained.upgrade().is_none());
    assert!(matches!(
        Storage::release(slot::Vacant::new(&mut MaybeUninit::uninit()).insert(send)),
        Availability::Released
    ));

    let config = key.server()?;
    let native = Arc::new(config.clone());
    let retained = Arc::downgrade(&native);
    let slots = endpoint::Sessions::<ServerConnection>::try_new(2).expect("session storage");
    let mut run = Tls::<ServerConnection>::try_runtime::<KeyTag<0>>(
        Limits::fixed::<2, 0, 0, { 64 * 1024 }>(),
        endpoint::Config::from(native).bind(&slots),
    )
    .expect("endpoint runtime");
    let (server, send) = run
        .try_open()
        .map_err(open::Error::into_cause)?
        .expect("server");
    drop(send);
    let (wire, send) = run
        .try_open()
        .map_err(open::Error::into_cause)?
        .expect("server retry");
    run.retry(wire, send);
    let native = Arc::new(config);
    let next_ref = Arc::downgrade(&native);
    run.reconfigure(native);
    let (next, send) = run
        .try_open()
        .map_err(open::Error::into_cause)?
        .expect("replacement server");
    drop(send);
    drop(run);
    assert!(retained.upgrade().is_some());
    assert!(next_ref.upgrade().is_some());
    drop(server);
    assert!(retained.upgrade().is_none());
    drop(next);
    assert!(next_ref.upgrade().is_none());
    Ok(())
}
