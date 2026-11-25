use std::pin;

use dope_manifold::network::listener::conn::write::body::{self, Failure};

use o3::{
    base::cell::region,
    buffer::resident::{self, bound},
};

#[test]
fn releases_bound_owner() {
    region::Token::scope_pinned(pin::pin!(resident::Domain::new()), |token, domain| {
        let budget = domain
            .get_mut()
            .try_budget(64, token.proof())
            .expect("resident budget");
        let owner = resident::Exact::try_copy(&budget, b"bound")
            .expect("resident owner")
            .into_shared();
        let expected = dope_net::link::egress::Charge::of(&owner);
        let rejected = body::prepare::<_, bound::AtMost<0>>(owner)
            .err().expect("retained owner exceeds zero bound");
        let (owner, cause) = rejected.into_parts();
        assert!(matches!(
            cause,
            Failure::Bound { charge, maximum: 0 } if charge == expected
        ));
        drop(owner);
        assert_eq!(budget.resident(), 0);
    });
}
