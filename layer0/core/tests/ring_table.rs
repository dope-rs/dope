use dope_core::ring::tuning;

#[test]
fn tuning_pins() {
    use std::{mem, num::NonZero};

    type Table = tuning::Table<NonZero<u64>, 7>;

    let mut table = Table::try_new(NonZero::<u32>::MIN).expect("tuning table");
    assert!(table.is_quiescent());
    assert!(table.vacant(1).is_none());
    let target = NonZero::<u64>::MIN;
    let address = {
        let state = table.vacant(0).expect("allocated state");
        let values = state.begin(target, NonZero::<u32>::MIN, None);
        values[0].set(17);
        values.as_ptr()
    };
    assert!(!table.is_quiescent());
    let mut moved = Table::try_new(NonZero::<u32>::MIN).expect("second tuning table");
    mem::swap(&mut table, &mut moved);
    assert!(table.is_quiescent());
    assert!(!moved.is_quiescent());
    assert!(moved.vacant(0).is_none());
    let occupied = moved.bind(0).expect("live echo");
    assert_eq!(occupied.target(), target);
    occupied.clear();
    assert!(moved.is_quiescent());
    {
        let state = moved.vacant(0).expect("retained allocation");
        let values = state.begin(target, NonZero::<u32>::MIN, None);
        assert_eq!(values.as_ptr(), address);
        assert_eq!(values[0].get(), 17);
    }
    moved.bind(0).expect("new echo").clear();
    assert!(moved.is_quiescent());
}
