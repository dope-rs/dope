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

#[test]
fn preserves_directives() {
    use o3::buffer::{resident, write::consume};

    let capacity = consume::Error::new(NonZero::<usize>::MIN.saturating_add(8), 4);
    let source = write::Cause::Shared(capacity);
    let error = resident::AllocError::Exhausted(alloc::Exhausted);
    let cause = reserve::Error::Spill { source, error };
    let failure = receive::Failure::Staging(cause);
    let spill = Reason::from(failure);
    assert_eq!(spill, Reason::Ingress(failure));
    let local = Reason::Local(LocalOrigin::ApiRequest);
    for (value, policy) in [
        (Directive::reconnect(local), Policy::Reconnect),
        (Directive::permanent(local), Policy::Permanent),
        (Directive::cut_retry(local), Policy::ImmediateReconnect),
        (Directive::cut_final(local), Policy::ImmediatePermanent),
    ] {
        assert_eq!((value.reason(), value.policy()), (local, policy));
        let explicit = Directive::with_policy(spill, policy);
        assert_eq!((explicit.reason(), explicit.policy()), (spill, policy));
    }
}

#[test]
fn reasons_map_to_causes() {
    for (reason, expected) in [
        (Reason::Local(LocalOrigin::ApiRequest), Cause::Handler),
        (Reason::Local(LocalOrigin::SideComplete), Cause::Handler),
        (
            Reason::Local(LocalOrigin::OperationCancelled),
            Cause::Handler,
        ),
        (Reason::Local(LocalOrigin::Superseded), Cause::Handler),
        (
            Reason::Local(LocalOrigin::ScheduledRotation),
            Cause::Handler,
        ),
        (Reason::Local(LocalOrigin::RuntimeShutdown), Cause::Drain),
        (Reason::Local(LocalOrigin::ResourceFailure), Cause::Handler),
        (Reason::Capacity(Capacity::IngressStaging), Cause::Capacity),
        (
            Reason::Capacity(Capacity::IngressRetention),
            Cause::Capacity,
        ),
        (Reason::Capacity(Capacity::Transport), Cause::Capacity),
        (
            Reason::Capacity(Capacity::IdentityExhausted),
            Cause::Capacity,
        ),
        (Reason::EndpointRetired, Cause::Drain),
        (Reason::Transport, Cause::Transport),
        (Reason::Timeout(Kind::Connect), Cause::Timeout),
        (Reason::Timeout(Kind::Inbound), Cause::Timeout),
        (Reason::Timeout(Kind::Send), Cause::Timeout),
        (Reason::Timeout(Kind::Lifetime), Cause::Timeout),
        (Reason::Protocol, Cause::Protocol),
        (Reason::Remote, Cause::PeerEof),
        (Reason::Receive(ParkError::Full), Cause::Capacity),
        (
            Reason::Ingress(receive::Failure::Contract),
            Cause::Application,
        ),
    ] {
        assert_eq!(reason.cause(), expected);
    }
}
