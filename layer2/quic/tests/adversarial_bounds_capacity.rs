use dope_quic::{
    conn::life::options::{Options, builder},
    proto::early::ReplayCap,
};

#[test]
fn invalid_limits() {
    assert!(matches!(
        Options::builder()
            .max_pmtu(u64::MAX)
            .try_build(),
        Err(builder::Invalid::Pmtu {
            actual,
            minimum: 1_200,
            maximum: 65_527,
        }) if actual == u64::MAX
    ));
    assert!(matches!(
        Options::builder().local_bidi(65_537).try_build(),
        Err(builder::Invalid::LocalBidi {
            actual: 65_537,
            minimum: 0,
            maximum: 65_536,
        })
    ));
    assert!(matches!(
        Options::builder().local_uni(65_537).try_build(),
        Err(builder::Invalid::LocalUni {
            actual: 65_537,
            minimum: 0,
            maximum: 65_536,
        })
    ));
    assert!(matches!(
        Options::builder()
            .events(usize::MAX)
            .try_build(),
        Err(builder::Invalid::StreamEvents {
            actual,
            minimum: 1,
            maximum: 65_536,
        }) if actual == usize::MAX
    ));
    assert!(ReplayCap::new(usize::MAX).is_none());
}
