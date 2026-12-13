use crate::common;

use std::{num::NonZero, sync::Arc};

use dope::core::driver::route::KeyTag;
use dope::manifold::network::wire::domain::{Allocate as _, Bootstrap as _};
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
    let config = Identity::from_seed(&[3; 32])
        .expect("server identity")
        .server()
        .expect("server policy");
    let limits = common::limits::<1>();
    let slots = Tls::try_storage(limits.connections).expect("session storage");
    let result = Tls::<ServerConnection, Growing>::try_runtime::<KeyTag<0>>(
        limits,
        endpoint::Config::from(Arc::new(config))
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
