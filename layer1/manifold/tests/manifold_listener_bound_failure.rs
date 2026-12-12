use {
    dope_manifold::network::conn::egress::{Failure, NonEmpty},
    dope_net::link::egress::data::raw::Payload as _,
    o3::{
        base::cell::region,
        buffer::{
            self,
            resident::{self, bound},
        },
    },
    std::pin,
};

#[test]
fn releases_bound_owner() {
    let mut domain = pin::pin!(resident::Domain::new());
    region::Seed::scope(&mut domain, |seed, domain| {
        let domain = domain.as_mut();
        let budget = domain
            .get_mut()
            .try_budget(64, seed)
            .expect("resident budget");
        let mut owner = resident::Exact::try_copy(budget.any(), b"bound")
            .expect("resident owner")
            .into_shared();
        buffer::raw::Store::restrict(
            buffer::raw::Input::try_select(&mut owner, 0..0).expect("empty owner range"),
        );
        let expected = owner.extent::<true>();
        let rejected = NonEmpty::<_, bound::AtMost<0>>::try_bound(owner)
            .err()
            .expect("retained owner exceeds zero bound");
        let (owner, cause) = rejected.into_parts();
        assert!(matches!(
            cause,
            Failure::Bound { charge, maximum: 0 } if charge == expected
        ));
        assert!(budget.resident() > 0);
        drop(owner);
        assert_eq!(budget.resident(), 0);
    });
}
