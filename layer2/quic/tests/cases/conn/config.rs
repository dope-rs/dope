use dope_quic::conn::life::options::capacity::{self, Capacity};
use dope_quic::conn::life::options::{self, Options};

use dope_quic::proto::param;

#[test]
fn param_bounds() {
    assert!(matches!(
        param::Set::builder().udp_max(1_199).try_build(),
        Err(param::Error::OutOfRange {
            id: 0x03,
            value: 1_199,
            minimum: 1_200,
            ..
        })
    ));
    for value in [21, u64::MAX] {
        assert!(
            param::Set::builder().ack_exponent(value).try_build()
                == Err(param::Error::OutOfRange {
                    id: 0x0a,
                    value,
                    minimum: 0,
                    maximum: 20,
                })
        );
    }
    assert!(matches!(
        param::Set::builder().cid_limit(1).try_build(),
        Err(param::Error::OutOfRange {
            id: 0x0e,
            value: 1,
            minimum: 2,
            ..
        })
    ));
}

#[test]
fn option_promotion() {
    let mut draft: options::Config = Default::default();
    draft.streams.receive_segments = 0;
    assert!(matches!(
        Options::try_from(draft),
        Err(options::Invalid {
            field: options::Field::ReceiveSegments,
            actual: 0,
            minimum: 1,
            maximum: 65_536,
        })
    ));
    let mut draft: options::Config = Default::default();
    draft.streams.max_send_bytes = 0;
    assert!(matches!(
        Options::try_from(draft),
        Err(options::Invalid {
            field: options::Field::SendBytes,
            actual: 0,
            minimum: 1,
            maximum,
        }) if maximum == usize::MAX as u64
    ));
    let mut draft: options::Config = Default::default();
    draft.path.max_pmtu = 1_199;
    assert!(matches!(
        Options::try_from(draft),
        Err(options::Invalid {
            field: options::Field::Pmtu,
            actual: 1_199,
            minimum: 1_200,
            maximum: 65_527,
        })
    ));
}

#[test]
fn datagram_capacity_proof() {
    let mut draft: options::Config = Default::default();
    draft.dgrams.pending = 65_537;
    assert!(matches!(
        Options::try_from(draft),
        Err(options::Invalid {
            field: options::Field::PendingDatagrams,
            actual: 65_537,
            minimum: 0,
            maximum: 65_536,
        })
    ));
    let mut draft: options::Config = Default::default();
    draft.dgrams.incoming = 65_537;
    assert!(matches!(
        Options::try_from(draft),
        Err(options::Invalid {
            field: options::Field::IncomingDatagrams,
            actual: 65_537,
            minimum: 0,
            maximum: 65_536,
        })
    ));
}

#[test]
fn stream_limit_proof() {
    let mut draft: options::Config = Default::default();
    draft.streams.receive_segments = 65_537;
    assert!(matches!(
        Options::try_from(draft),
        Err(options::Invalid {
            field: options::Field::ReceiveSegments,
            actual: 65_537,
            minimum: 1,
            maximum: 65_536,
        })
    ));
    let mut draft: options::Config = Default::default();
    draft.streams.max_send_resident = 0;
    assert!(matches!(
        Options::try_from(draft),
        Err(options::Invalid {
            field: options::Field::SendResident,
            actual: 0,
            minimum: 1,
            maximum,
        }) if maximum == usize::MAX as u64
    ));
    let mut draft: options::Config = Default::default();
    draft.streams.send_segments = 65_537;
    assert!(matches!(
        Options::try_from(draft),
        Err(options::Invalid {
            field: options::Field::SendSegments,
            actual: 65_537,
            minimum: 1,
            maximum: 65_536,
        })
    ));
}

#[test]
fn path_limit_proof() {
    let params = (param::Set::builder()
        .initial_data((1 << 30) + 1)
        .try_build())
    .expect("fixture transport parameters");
    assert!(matches!(
        Options::try_from(params),
        Err(options::Invalid {
            field: options::Field::InitialData,
            actual: 1_073_741_825,
            minimum: 0,
            maximum: 1_073_741_824,
        })
    ));
    let params =
        (param::Set::builder().cid_limit(9).try_build()).expect("fixture transport parameters");
    assert!(matches!(
        Options::try_from(params),
        Err(options::Invalid {
            field: options::Field::ConnectionIds,
            actual: 9,
            minimum: 2,
            maximum: 8,
        })
    ));
}

#[test]
fn stream_count_proof() {
    let params = (param::Set::builder().bidi_count(65_537).try_build())
        .expect("fixture transport parameters");
    assert!(matches!(
        Options::try_from(params),
        Err(options::Invalid {
            field: options::Field::PeerBidi,
            actual: 65_537,
            minimum: 0,
            maximum: 65_536,
        })
    ));
    let params = (param::Set::builder().uni_count(65_537).try_build())
        .expect("fixture transport parameters");
    assert!(matches!(
        Options::try_from(params),
        Err(options::Invalid {
            field: options::Field::PeerUni,
            actual: 65_537,
            minimum: 0,
            maximum: 65_536,
        })
    ));
    let params = (param::Set::builder()
        .bidi_count(65_536)
        .uni_count(65_536)
        .try_build())
    .expect("fixture transport parameters");
    let mut draft: options::Config = Default::default();
    draft.path.params = params;
    draft.streams.local_bidi = 65_536;
    draft.streams.local_uni = 65_536;
    assert!(Options::try_from(draft).is_ok());
}

#[test]
fn packet_journal() {
    assert!(matches!(
        Capacity::<capacity::Packet>::try_from(1),
        Err(options::Invalid {
            field: options::Field::PacketJournal,
            actual: 1,
            minimum: 2,
            maximum: 65_535,
        })
    ));
    assert!(Capacity::<capacity::Packet>::try_from(2).is_ok());
    assert!(matches!(
        Capacity::<capacity::Packet>::try_from(65_536),
        Err(options::Invalid {
            field: options::Field::PacketJournal,
            actual: 65_536,
            minimum: 2,
            maximum: 65_535,
        })
    ));
}

#[test]
fn crypto_journal() {
    assert!(matches!(
        Capacity::<capacity::Crypto>::try_from(0),
        Err(options::Invalid {
            field: options::Field::CryptoJournal,
            actual: 0,
            minimum: 1,
            maximum: 65_535,
        })
    ));
    assert!(Capacity::<capacity::Crypto>::try_from(1).is_ok());
    assert!(matches!(
        Capacity::<capacity::Crypto>::try_from(65_536),
        Err(options::Invalid {
            field: options::Field::CryptoJournal,
            actual: 65_536,
            minimum: 1,
            maximum: 65_535,
        })
    ));
}

#[test]
fn control_journal() {
    assert!(matches!(
        Capacity::<capacity::Control>::try_from(31),
        Err(options::Invalid {
            field: options::Field::ControlJournal,
            actual: 31,
            minimum: 32,
            maximum: 65_535,
        })
    ));
    assert!(Capacity::<capacity::Control>::try_from(32).is_ok());
    assert!(matches!(
        Capacity::<capacity::Control>::try_from(65_536),
        Err(options::Invalid {
            field: options::Field::ControlJournal,
            actual: 65_536,
            minimum: 32,
            maximum: 65_535,
        })
    ));
}

#[test]
fn stream_journal() {
    assert!(matches!(
        Capacity::<capacity::Stream>::try_from(31),
        Err(options::Invalid {
            field: options::Field::StreamJournal,
            actual: 31,
            minimum: 32,
            maximum: 65_535,
        })
    ));
    assert!(Capacity::<capacity::Stream>::try_from(32).is_ok());
    assert!(matches!(
        Capacity::<capacity::Stream>::try_from(65_536),
        Err(options::Invalid {
            field: options::Field::StreamJournal,
            actual: 65_536,
            minimum: 32,
            maximum: 65_535,
        })
    ));
}
