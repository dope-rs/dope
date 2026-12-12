use {
    dope_manifold::{
        app::receive,
        client::{
            close::{Capacity, Directive, LocalOrigin, Policy, Reason},
            deadline::Kind,
        },
        network::conn::{Cause, event::ParkError},
    },
    o3::{
        alloc,
        buffer::resident::{staging::reserve, write},
    },
    std::num::NonZero,
};

const POLICIES: [Policy; 4] = [
    Policy::Reconnect,
    Policy::Permanent,
    Policy::ImmediateReconnect,
    Policy::ImmediatePermanent,
];

#[test]
fn preserves_directives() {
    let reason = Reason::Local(LocalOrigin::ApiRequest);
    for (value, policy) in [
        (Directive::reconnect(reason), Policy::Reconnect),
        (Directive::permanent(reason), Policy::Permanent),
        (Directive::cut_retry(reason), Policy::ImmediateReconnect),
        (Directive::cut_final(reason), Policy::ImmediatePermanent),
    ] {
        assert_eq!(value.reason(), reason);
        assert_eq!(value.policy(), policy);
    }
}

#[test]
fn retains_spill_cause() {
    use dope_manifold::app::receive;
    use o3::buffer::{resident, write::consume};

    let capacity = consume::Error::new(NonZero::<usize>::MIN.saturating_add(8), 4);
    let source = write::Cause::Shared(capacity);
    let error = resident::AllocError::Exhausted(alloc::Exhausted);
    let cause = reserve::Error::Spill { source, error };
    let failure = receive::Failure::Staging(cause);
    let reason = Reason::from(failure);
    assert_eq!(reason, Reason::Ingress(failure));
    for policy in POLICIES {
        let value = Directive::with_policy(reason, policy);
        assert_eq!(value.reason(), reason);
        assert_eq!(value.policy(), policy);
    }
}

fn class(reason: Reason) -> Cause {
    match reason {
        Reason::Local(LocalOrigin::RuntimeShutdown) | Reason::EndpointRetired => Cause::Drain,
        Reason::Local(
            LocalOrigin::ApiRequest
            | LocalOrigin::SideComplete
            | LocalOrigin::OperationCancelled
            | LocalOrigin::Superseded
            | LocalOrigin::ScheduledRotation
            | LocalOrigin::ResourceFailure,
        ) => Cause::Handler,
        Reason::Capacity(_) | Reason::Receive(_) => Cause::Capacity,
        Reason::Transport => Cause::Transport,
        Reason::Timeout(_) => Cause::Timeout,
        Reason::Protocol => Cause::Protocol,
        Reason::Remote => Cause::PeerEof,
        Reason::Ingress(_) => Cause::Application,
        Reason::Egress(_) => Cause::Egress,
    }
}

#[test]
fn reasons_map_to_causes() {
    for reason in [
        Reason::Local(LocalOrigin::ApiRequest),
        Reason::Local(LocalOrigin::SideComplete),
        Reason::Local(LocalOrigin::OperationCancelled),
        Reason::Local(LocalOrigin::Superseded),
        Reason::Local(LocalOrigin::ScheduledRotation),
        Reason::Local(LocalOrigin::RuntimeShutdown),
        Reason::Local(LocalOrigin::ResourceFailure),
        Reason::Capacity(Capacity::IngressStaging),
        Reason::Capacity(Capacity::IngressRetention),
        Reason::Capacity(Capacity::Transport),
        Reason::Capacity(Capacity::IdentityExhausted),
        Reason::EndpointRetired,
        Reason::Transport,
        Reason::Timeout(Kind::Connect),
        Reason::Timeout(Kind::Inbound),
        Reason::Timeout(Kind::Send),
        Reason::Timeout(Kind::Lifetime),
        Reason::Protocol,
        Reason::Remote,
        Reason::Receive(ParkError::Full),
        Reason::Ingress(receive::Failure::Contract),
    ] {
        assert_eq!(reason.cause(), class(reason));
    }
}
