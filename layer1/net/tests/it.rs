use dope_net::link::egress::Resident;
use o3::buffer::segments::assembly::Overflow;

#[test]
fn preserves_operands() {
    let current = Resident::new(u32::MAX);
    let added = Resident::new(1);
    assert_eq!(current.checked_add(added), Err(Overflow { current, added }));
}
