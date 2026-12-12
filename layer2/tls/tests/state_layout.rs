use dope_tls::{
    config::keys::Identity,
    tls::{Tls, endpoint},
};
use rustls::ServerConnection;
use std::{num::NonZero, sync::Arc};

use dope::manifold::network::wire::domain::{Bootstrap as _, Limits};
use dope_tls::tls::endpoint::layout;

const CONNECTIONS: usize = 1_024;
const RETAINED: usize = 4_096;
const MAX_PLAIN: usize = 16_384;
const STAGING: usize = 66_580;

fn server_config() -> Arc<rustls::ServerConfig> {
    let config = Identity::from_seed(&[3; 32])
        .expect("server identity")
        .server()
        .expect("server policy");
    Arc::new(config)
}

#[test]
fn default_bound_is_exact() {
    let limits = Limits::fixed::<CONNECTIONS, RETAINED, 0, { 64 * 1024 }>();
    let layout = endpoint::Config::from(server_config())
        .plan()
        .layout(limits)
        .expect("default endpoint layout must be representable");

    assert_eq!(layout.payload(), 65 * MAX_PLAIN + 128 * STAGING);
}

#[test]
fn budgets_are_independent() {
    let limits = Limits::fixed::<CONNECTIONS, RETAINED, 0, { 64 * 1024 }>();
    let config = server_config();
    let split = endpoint::Config::from(config.clone())
        .with_staged(layout::Staged::fixed::<17>())
        .with_send(NonZero::<usize>::MIN.saturating_add(22))
        .plan()
        .layout(limits)
        .expect("explicit split budgets must be representable");
    assert_eq!(split.payload(), 18 * MAX_PLAIN + 23 * STAGING);

    let capped = endpoint::Config::from(config)
        .with_staged(layout::Staged::fixed::<{ (CONNECTIONS * 2) as u32 }>())
        .with_send(NonZero::<usize>::MAX)
        .plan()
        .layout(limits)
        .expect("independent budgets must fit their domains");
    assert_eq!(
        capped.payload(),
        (CONNECTIONS * 2 + 1) * MAX_PLAIN + CONNECTIONS * STAGING
    );
}

#[test]
fn resident_sets_slots() {
    const BYTES: usize = 16 * 1024 * 1024;
    let slots = BYTES.div_ceil(MAX_PLAIN);
    let limits = Limits::fixed::<1, 1, BYTES, { 64 * 1024 }>();
    let layout = endpoint::Config::from(server_config())
        .plan()
        .layout(limits)
        .expect("resident receive budget must be representable");

    assert_eq!(layout.payload(), (slots + 1) * MAX_PLAIN + STAGING);
}

#[test]
fn zero_staged_keeps_one() {
    let staged = endpoint::Config::from(server_config())
        .with_staged(layout::Staged::fixed::<0>())
        .plan()
        .layout(Limits::fixed::<CONNECTIONS, 0, 0, { 64 * 1024 }>())
        .expect("the active record cursor must remain available");
    assert_eq!(staged.payload(), MAX_PLAIN + 128 * STAGING);
}

#[test]
fn rejects_staged_overflow() {
    let result = layout::Staged::try_from(usize::MAX);
    assert!(
        result.is_err(),
        "an oversized staged count must be rejected"
    );
    let error = result.err().expect("oversized staged count");
    assert!(matches!(
        error,
        layout::Error::Staged { actual: usize::MAX, maximum }
            if maximum == u32::MAX as usize - 1
    ));
}

#[test]
fn rejects_warm_over_cap() {
    use dope::core::driver::route::KeyTag;
    use dope::net::Resource;
    use o3::buffer::pool::{Growing, GrowingError};

    let warm = NonZero::<u32>::MIN.saturating_add(2);
    let slots = endpoint::Sessions::try_new(1).expect("session storage");
    let result = Tls::<ServerConnection, Growing>::try_runtime::<KeyTag<0>>(
        Limits::fixed::<1, 0, 0, { 64 * 1024 }>(),
        endpoint::Config::from(server_config())
            .with_growth(warm)
            .bind(&slots),
    );
    assert!(matches!(
        result,
        Err(Resource::Pool(GrowingError::Warm {
            requested: actual,
            maximum: 2,
        })) if actual == warm
    ));
}
