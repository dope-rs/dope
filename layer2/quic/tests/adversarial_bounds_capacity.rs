use dope_quic::conn::life::options::{self, Options};

#[test]
fn invalid_limits() {
    let mut draft: options::Config = Default::default();
    draft.path.max_pmtu = u64::MAX;
    assert!(matches!(
        Options::try_from(draft),
        Err(options::Invalid {
            field: options::Field::Pmtu,
            actual,
            minimum: 1_200,
            maximum: 65_527,
        }) if actual == u64::MAX
    ));
    let mut draft: options::Config = Default::default();
    draft.streams.local_bidi = 65_537;
    assert!(matches!(
        Options::try_from(draft),
        Err(options::Invalid {
            field: options::Field::LocalBidi,
            actual: 65_537,
            minimum: 0,
            maximum: 65_536,
        })
    ));
    let mut draft: options::Config = Default::default();
    draft.streams.local_uni = 65_537;
    assert!(matches!(
        Options::try_from(draft),
        Err(options::Invalid {
            field: options::Field::LocalUni,
            actual: 65_537,
            minimum: 0,
            maximum: 65_536,
        })
    ));
    let mut draft: options::Config = Default::default();
    draft.streams.events = usize::MAX;
    assert!(matches!(
        Options::try_from(draft),
        Err(options::Invalid {
            field: options::Field::StreamEvents,
            actual,
            minimum: 1,
            maximum: 65_536,
        }) if actual == usize::MAX as u64
    ));
}
