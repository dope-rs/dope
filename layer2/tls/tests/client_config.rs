use rustls::{ClientConnection, ServerConnection};
use std::sync::Arc;

use dope::core::driver::route::KeyTag;
use dope::manifold::network::wire::domain::{Bootstrap as _, Limits, Reconfigure as _};
use dope::manifold::network::wire::open::Runtime as _;
use dope_test::alloc::Tracker;
use dope_tls::{
    config::{Ext as _, raw::Identity},
    roots::Ext as _,
    tls::{Tls, client::Plan, endpoint},
};
use rustls::{ClientConfig, RootCertStore, pki_types::ServerName};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn root_allocation_fails() {
    let result = Tracker::fail_after(0, RootCertStore::try_webpki);
    assert!(matches!(result, Err(o3::alloc::Error::Exhausted)));
}

#[test]
fn webpki_roots_build() {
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
fn configs_stay_alive() {
    let key = Identity::from_seed(&[9; 32]).expect("server key");
    let native = Arc::new(Identity::client(key.public_key()).expect("client config"));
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
    let (client, send) = match run.try_open() {
        Ok(parts) => parts,
        Err(_) => None,
    }
    .expect("client");
    drop(send);
    drop(run);
    assert!(retained.upgrade().is_some());
    drop(client);
    assert!(retained.upgrade().is_none());

    let config = key.server().expect("server config");
    let native = Arc::new(config.clone());
    let retained = Arc::downgrade(&native);
    let slots = endpoint::Sessions::<ServerConnection>::try_new(2).expect("session storage");
    let mut run = Tls::<ServerConnection>::try_runtime::<KeyTag<0>>(
        Limits::fixed::<2, 0, 0, { 64 * 1024 }>(),
        endpoint::Config::from(native).bind(&slots),
    )
    .expect("endpoint runtime");
    let (server, send) = match run.try_open() {
        Ok(parts) => parts,
        Err(_) => None,
    }
    .expect("server");
    drop(send);
    assert!(match run.try_open() {
        Ok(Some((wire, send))) => {
            run.retry(wire, send);
            true
        }
        Ok(None) | Err(_) => false,
    });
    let native = Arc::new(config);
    let next_ref = Arc::downgrade(&native);
    run.reconfigure(native);
    let (next, send) = match run.try_open() {
        Ok(parts) => parts,
        Err(_) => None,
    }
    .expect("replacement server");
    drop(send);
    drop(run);
    assert!(retained.upgrade().is_some());
    assert!(next_ref.upgrade().is_some());
    drop(server);
    assert!(retained.upgrade().is_none());
    drop(next);
    assert!(next_ref.upgrade().is_none());
}
