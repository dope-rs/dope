use std::{num::NonZero, sync::Arc};

use dope::core::driver::route::KeyTag;
use dope::manifold::network::wire::domain::{Bootstrap as _, Limits};
use dope::net::Resource;
use dope_tls::{
    config::keys::Identity,
    tls::{
        Tls,
        endpoint::{self, layout},
    },
};
use o3::buffer::pool::{Growing, GrowingError};
use rustls::ServerConnection;

const CONNECTIONS: usize = 1_024;
const MAX_PLAIN: usize = 16_384;
const STAGING: usize = 66_580;

fn server() -> endpoint::Config {
    let config = Identity::from_seed(&[3; 32])
        .expect("server identity")
        .server()
        .expect("server policy");
    endpoint::Config::from(Arc::new(config))
}

#[test]
fn payload_budgets() {
    const BYTES: usize = 16 * 1024 * 1024;
    let limits = Limits::fixed::<CONNECTIONS, 4096, 0, { 64 * 1024 }>();
    let config = server();
    let base = config.plan();
    let config = config.with_staged(layout::Staged::fixed::<0>());
    let zero = config.plan();
    let config = config
        .with_staged(layout::Staged::fixed::<17>())
        .with_send(NonZero::<usize>::MIN.saturating_add(22));
    let split = config.plan();
    let capped = config
        .with_staged(layout::Staged::fixed::<{ (CONNECTIONS * 2) as u32 }>())
        .with_send(NonZero::<usize>::MAX)
        .plan();
    let none = Limits::fixed::<CONNECTIONS, 0, 0, { 64 * 1024 }>();
    let resident = Limits::fixed::<1, 1, BYTES, { 64 * 1024 }>();
    for (plan, limits, plain, send) in [
        (base, limits, 65, 128),
        (split, limits, 18, 23),
        (capped, limits, CONNECTIONS * 2 + 1, CONNECTIONS),
        (base, resident, BYTES.div_ceil(MAX_PLAIN) + 1, 1),
        (zero, none, 1, 128),
    ] {
        let layout = plan.layout(limits).expect("endpoint layout");
        assert_eq!(layout.payload(), plain * MAX_PLAIN + send * STAGING);
    }
}

#[test]
fn rejects_staged_overflow() {
    assert!(matches!(
        layout::Staged::try_from(usize::MAX),
        Err(layout::Error::Staged { actual: usize::MAX, maximum })
            if maximum == u32::MAX as usize - 1
    ));
}

#[test]
fn rejects_warm_over_cap() {
    let warm = NonZero::<u32>::MIN.saturating_add(2);
    let slots = endpoint::Sessions::try_new(1).expect("session storage");
    let result = Tls::<ServerConnection, Growing>::try_runtime::<KeyTag<0>>(
        Limits::fixed::<1, 0, 0, { 64 * 1024 }>(),
        server().with_growth(warm).bind(&slots),
    );
    assert!(matches!(
        result,
        Err(Resource::Pool(GrowingError::Warm {
            requested: actual,
            maximum: 2,
        })) if actual == warm
    ));
}
