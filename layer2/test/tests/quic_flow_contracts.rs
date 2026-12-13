use std::num::NonZero;

use dope_test::quic::{
    Datagram, EncodeError, FlowOracle, HEADER_BYTES, Lane, Observation, Oracle, ShapeError,
    Violation, net,
};
use o3::alloc;

#[test]
fn shape_bounds() {
    use ShapeError::{Bytes, Count, Flows, Payload, PerFlow};

    let flows = usize::MAX;
    let per_flow = 2;
    let count = 2;
    let payload = usize::MAX;
    let required = HEADER_BYTES;
    let actual = required - 1;
    for (flows, count, size, cause) in [
        (0, 0, 0, Flows { actual: 0 }),
        (1, 0, 0, PerFlow { actual: 0 }),
        (1, 1, actual, Payload { actual, required }),
        (flows, per_flow, required, Count { flows, per_flow }),
        (1, count, payload, Bytes { count, payload }),
    ] {
        assert_eq!(Datagram::try_new(flows, count, size), Err(cause));
    }
    let huge = Datagram::try_new(1, 1, payload).expect("representable total byte count");
    assert_eq!(
        huge.try_payload(0, 0),
        Err(EncodeError::Allocation(alloc::Error::Overflow))
    );
}

#[test]
fn encoding_bounds() {
    let scenario = Datagram::try_new(1, 1, 17).expect("valid scenario");
    let mut payload = [0; 17];
    scenario.encode(0, 0, &mut payload).expect("exact buffer");
    assert_eq!(
        Oracle::new(scenario).observe(&payload),
        Ok(Observation {
            flow: 0,
            sequence: 0
        })
    );
    let actual = 1;
    let count = 1;
    for (flow, sequence, cause) in [
        (1, 0, EncodeError::Flow { actual, count }),
        (0, 1, EncodeError::Sequence { actual, count }),
    ] {
        assert_eq!(scenario.encode(flow, sequence, &mut payload), Err(cause));
        assert_eq!(scenario.try_payload(flow, sequence), Err(cause));
    }
    assert_eq!(
        scenario.encode(0, 0, &mut payload[..16]),
        Err(EncodeError::Length {
            actual: 16,
            expected: 17
        })
    );
}

#[test]
fn complete_once() -> Result<(), EncodeError> {
    for (flows, count, size, start) in [(2, 3, 32, 0), (1, 65, HEADER_BYTES, 63)] {
        let scenario = Datagram::try_new(flows, count, size).expect("valid scenario");
        let mut oracle = Oracle::new(scenario);
        let payload = &mut [0; 32][..size];
        for flow in 0..flows {
            for sequence in start..count {
                scenario.encode(flow, sequence, payload)?;
                assert_eq!(oracle.observe(payload), Ok(Observation { flow, sequence }));
            }
        }
        let first = scenario.try_payload(0, start)?;
        assert_eq!(
            oracle.observe(&first),
            Err(Violation::Duplicate {
                flow: 0,
                sequence: start
            })
        );
        assert_eq!(oracle.delivered(), flows * (count - start));
        assert_eq!(oracle.is_complete(), start == 0);
        if start == 0 {
            let done = oracle.finish().expect("complete scenario");
            assert_eq!(done.delivered(), scenario.total());
            assert_eq!(done.bytes(), scenario.total() * size);
        }
    }
    Ok(())
}

#[test]
fn flow_state_is_disjoint() -> Result<(), EncodeError> {
    let scenario = Datagram::try_new(2, 3, 24).expect("valid scenario");
    let explicit = FlowOracle::try_new(scenario, 0).expect("first flow");
    let mut payload = scenario.try_payload(1, 0)?;
    let (mut bound, seen) = FlowOracle::bind(scenario, &payload).expect("bind and record");
    assert_eq!((seen.flow, seen.sequence, bound.delivered()), (1, 0, 1));
    assert_eq!(
        bound.observe(&payload),
        Err(Violation::Duplicate {
            flow: 1,
            sequence: 0
        })
    );
    for (flow, mut oracle, start) in [(0, explicit, 0), (1, bound, 1)] {
        for sequence in start..scenario.per_flow() {
            scenario.encode(flow, sequence, &mut payload)?;
            assert_eq!(oracle.observe(&payload), Ok(Observation { flow, sequence }));
        }
        assert_eq!(oracle.delivered(), scenario.per_flow());
        let done = oracle.finish().expect("complete flow");
        assert_eq!(done.delivered(), scenario.per_flow());
        assert_eq!(done.bytes(), scenario.per_flow() * 24);
    }
    Ok(())
}

#[test]
fn missing_keeps_flow() -> Result<(), EncodeError> {
    let scenario = Datagram::try_new(2, 65, HEADER_BYTES).expect("valid scenario");
    let mut oracle = FlowOracle::try_new(scenario, 1).expect("second flow");
    let mut payload = scenario.try_payload(1, 63)?;
    oracle.observe(&payload).expect("out-of-order payload");
    for sequence in (0..63).chain(64..65) {
        assert_eq!(oracle.missing(), Some(Observation { flow: 1, sequence }));
        scenario.encode(1, sequence, &mut payload)?;
        oracle.observe(&payload).expect("distinct payload");
    }
    assert_eq!(oracle.missing(), None);
    let done = oracle.finish().expect("all identities remain recorded");
    assert_eq!(done.delivered(), scenario.per_flow());
    Ok(())
}

#[test]
fn transport_conservation() -> Result<(), net::Violation> {
    use net::{Outcome::Sent, Violation::*};
    assert!(!Lane::Plain.is_gso());
    assert!(Lane::Gso.is_gso());
    let batch = NonZero::new(8).expect("nonzero batch");
    let mut oracle = net::Oracle::default();
    assert_eq!(
        oracle.accept(batch, 0, true),
        Err(EmptyAcceptance {
            datagrams: batch,
            bytes: 0
        })
    );
    assert_eq!(
        oracle.accept(batch, 9600, false),
        Err(InvalidSegmentation {
            datagrams: batch,
            is_gso: false
        })
    );
    assert!(oracle.is_complete());
    oracle.accept(NonZero::<usize>::MIN, 1200, false)?;
    oracle.accept(batch, 9600, true)?;
    assert_eq!(
        oracle.settle(1200, Sent(1199)),
        Err(PartialDatagram {
            owner_bytes: 1200,
            sent_bytes: 1199
        })
    );
    oracle.settle(1200, Sent(1200))?;
    assert_eq!(
        oracle.finish(),
        Err(Incomplete {
            outstanding_operations: 1,
            outstanding_bytes: 9600
        })
    );
    oracle.settle(9600, Sent(9600))?;
    assert!(oracle.is_complete());
    let done = oracle.finish()?;
    assert_eq!(done.operations(), 2);
    assert_eq!(done.datagrams(), 9);
    assert_eq!(done.gso_ops(), 1);
    assert_eq!(done.saved_ops(), 7);
    assert_eq!(done.max_batch(), 8);
    assert_eq!(done.peak_bytes(), 10_800);
    Ok(())
}

#[test]
fn keeps_transport_bounds() -> Result<(), net::Violation> {
    use net::{Outcome, Violation::*};
    let mut oracle = net::Oracle::default();
    let current = usize::MAX - 1;
    let batch = NonZero::new(current).expect("nonzero batch");
    oracle.accept(batch, current, true)?;
    let one = NonZero::<usize>::MIN;
    let two = one.saturating_add(1);
    assert_eq!(
        oracle.accept(one, 2, false),
        Err(AcceptedBytesOverflow { current, added: 2 })
    );
    assert_eq!(
        oracle.accept(two, 1, true),
        Err(AcceptedDatagramsOverflow {
            current,
            added: two
        })
    );
    oracle.accept(one, 1, false)?;
    oracle.settle(current, Outcome::Shutdown)?;
    assert_eq!(
        oracle.settle(2, Outcome::Failed),
        Err(OutstandingBytesUnderflow {
            current: 1,
            removed: 2
        })
    );
    oracle.settle(1, Outcome::Failed)?;
    let done = oracle.finish()?;
    assert_eq!((done.failed_ops(), done.shutdowns()), (1, 1));
    assert_eq!(done.saved_ops(), usize::MAX - 2);
    Ok(())
}
