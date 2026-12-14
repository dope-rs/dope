use crate::common::work::{Slot, SlotGraph};

#[test]
fn take_turns() {
    let ready = [Slot::Zero, Slot::One, Slot::Two];
    let mut arb = SlotGraph::new();
    for (turn, expected) in ready.into_iter().cycle().take(7).enumerate() {
        let last = ready[turn.min(2)];
        let source = arb.slots().find(|&slot| slot <= last).expect("ready");
        assert!(source == expected);
        arb.account(source);
    }
}

#[test]
fn skips_idle() {
    let mut arb = SlotGraph::new();
    arb.account(Slot::Zero);
    let ready = |slot: &Slot| matches!(slot, Slot::One | Slot::Three);
    let source = arb.slots().find(ready).expect("ready");
    assert!(source == Slot::One);
    arb.account(source);
    assert!(arb.slots().find(ready) == Some(Slot::Three));
    assert!(arb.take() == Slot::Two);
}

#[test]
fn count_src() {
    let mut arb = SlotGraph::new();
    let source = arb.slots().find(|&slot| slot == Slot::Two).expect("ready");
    arb.account(source);
    assert!(arb.slots().find(|_| false).is_none());
    assert!(arb.take() == Slot::Three);
    assert!(arb.take() == Slot::Zero);
}
