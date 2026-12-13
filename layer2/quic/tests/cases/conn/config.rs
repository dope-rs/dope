use dope_quic::{
    conn::life::options::{
        self, Field, Options,
        capacity::{self, Capacity},
    },
    proto::param,
    wire::varint::VarInt,
};

#[test]
fn param_bounds() {
    for (draft, id, value, minimum, maximum) in [
        (
            param::Set::builder().udp_max(1199),
            3,
            1199,
            1200,
            VarInt::MAX,
        ),
        (param::Set::builder().ack_exponent(21), 10, 21, 0, 20),
        (
            param::Set::builder().ack_exponent(u64::MAX),
            10,
            u64::MAX,
            0,
            20,
        ),
        (param::Set::builder().cid_limit(1), 14, 1, 2, VarInt::MAX),
    ] {
        assert_eq!(
            draft.try_build().err(),
            Some(param::Error::OutOfRange {
                id,
                value,
                minimum,
                maximum
            })
        );
    }
}

fn rejection<T>(result: Result<T, options::Invalid>) -> (Field, u64, u64, u64) {
    let error = result.err().expect("invalid configuration");
    (error.field, error.actual, error.minimum, error.maximum)
}

#[test]
fn invalid_options() {
    let max = usize::MAX as u64;
    for case @ (field, value, ..) in [
        (Field::Pmtu, 1199, 1200, 65_527),
        (Field::Pmtu, u64::MAX, 1200, 65_527),
        (Field::PendingDatagrams, 65_537, 0, 65_536),
        (Field::IncomingDatagrams, 65_537, 0, 65_536),
        (Field::StreamEvents, max, 1, 65_536),
        (Field::ReceiveSegments, 0, 1, 65_536),
        (Field::ReceiveSegments, 65_537, 1, 65_536),
        (Field::SendBytes, 0, 1, max),
        (Field::SendResident, 0, 1, max),
        (Field::SendSegments, 65_537, 1, 65_536),
        (Field::LocalBidi, 65_537, 0, 65_536),
        (Field::LocalUni, 65_537, 0, 65_536),
    ] {
        let mut draft = options::Config::default();
        match field {
            Field::Pmtu => draft.path.max_pmtu = value,
            Field::PendingDatagrams => draft.dgrams.pending = value as usize,
            Field::IncomingDatagrams => draft.dgrams.incoming = value as usize,
            Field::StreamEvents => draft.streams.events = value as usize,
            Field::ReceiveSegments => draft.streams.receive_segments = value as usize,
            Field::SendBytes => draft.streams.max_send_bytes = value as usize,
            Field::SendResident => draft.streams.max_send_resident = value as usize,
            Field::SendSegments => draft.streams.send_segments = value as usize,
            Field::LocalBidi => draft.streams.local_bidi = value as usize,
            Field::LocalUni => draft.streams.local_uni = value as usize,
            _ => unreachable!("field"),
        }
        assert_eq!(rejection(Options::try_from(draft)), case);
    }
}

#[test]
fn parameter_limits() {
    let limit = 1 << 30;
    for (draft, expected) in [
        (
            param::Set::builder().initial_data(limit + 1),
            (Field::InitialData, limit + 1, 0, limit),
        ),
        (
            param::Set::builder().cid_limit(9),
            (Field::ConnectionIds, 9, 2, 8),
        ),
        (
            param::Set::builder().bidi_count(65_537),
            (Field::PeerBidi, 65_537, 0, 65_536),
        ),
        (
            param::Set::builder().uni_count(65_537),
            (Field::PeerUni, 65_537, 0, 65_536),
        ),
    ] {
        let params = draft.try_build().expect("transport parameters");
        assert_eq!(rejection(Options::try_from(params)), expected);
    }

    let mut draft = options::Config::default();
    draft.path.params = param::Set::builder()
        .bidi_count(65_536)
        .uni_count(65_536)
        .try_build()
        .expect("maximum stream counts");
    draft.streams.local_bidi = 65_536;
    draft.streams.local_uni = 65_536;
    assert!(Options::try_from(draft).is_ok());
}

#[test]
fn journal_bounds() {
    fn check<R: capacity::Role>(field: Field, min: usize) {
        for value in [min - 1, 65_536] {
            assert_eq!(
                rejection(Capacity::<R>::try_from(value)),
                (field, value as u64, min as u64, 65_535)
            );
        }
        assert!(Capacity::<R>::try_from(min).is_ok());
    }

    check::<capacity::Packet>(Field::PacketJournal, 2);
    check::<capacity::Crypto>(Field::CryptoJournal, 1);
    check::<capacity::Control>(Field::ControlJournal, 32);
    check::<capacity::Stream>(Field::StreamJournal, 32);
}
