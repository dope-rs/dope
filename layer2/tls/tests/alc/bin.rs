use crate::common;
use rustls::ServerConnection;

use std::sync::Arc;

use crate::common::native::reentry::{CONTEXT, Context, Reentrant};
use dope::core::driver::route::KeyTag;
use dope::manifold::network::wire::domain::{Allocate as _, Bootstrap as _};
use dope::net::{BindingError, Resource};
use dope_test::alloc::Tracker;
use dope_tls::{
    config::keys::Identity,
    tls::{Tls, endpoint},
};


#[test]
fn rejects_reentry() {
    let config = Arc::new(
        Identity::from_seed(&[11; 32])
            .expect("server identity")
            .server()
            .expect("server configuration"),
    );
    let limits = common::limits::<1>();
    for (after, exhaust) in [(0, false), (2, false), (2, true)] {
        let sessions = Tls::try_storage(limits.connections).expect("one session slot");
        CONTEXT.with_borrow_mut(|owner| {
            *owner = Some(Context {
                sessions,
                config: config.clone(),
            });
        });

        let ((outer, inner), activity) = Tracker::activity(|| {
            let observed = CONTEXT.with_borrow(|owner| {
                let owner = owner.as_ref().expect("binding context");
                let bind = || {
                    Tls::<ServerConnection>::try_runtime::<KeyTag<0>>(
                        limits,
                        endpoint::Config::from(owner.config.clone()).bind(&owner.sessions),
                    )
                };
                let (outer, inner) = Reentrant::on_alloc(after, || {
                    if exhaust {
                        Tracker::fail_after(5, bind)
                    } else {
                        bind()
                    }
                });
                (outer.err(), inner)
            });
            CONTEXT.with_borrow_mut(|owner| drop(owner.take()));
            observed
        });

        assert!(matches!(inner, Some(Ok(()))), "inner binding: {inner:?}");
        if exhaust {
            assert!(matches!(
                outer,
                Some(Resource::Queue(o3::alloc::Error::Exhausted))
            ));
        } else {
            assert!(matches!(
                outer,
                Some(Resource::Binding(BindingError::AlreadyBound))
            ));
        }
        assert_eq!(activity.allocations, activity.deallocations);
        assert_eq!(activity.allocated_bytes, activity.deallocated_bytes);
    }
    drop(config);
}
