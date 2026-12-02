use dope_core::io::transfer;
use dope_manifold::network::connection::egress;
use dope_net::link::egress::data;
use dope_net::link::egress::data::raw::Payload as _;
use o3::buffer::{self, resident, storage};

#[test]
fn receive_owner_moves() {
    let src = (storage::Shared::try_copy(b"receive-echo"))
        .expect("the echo fixture must fit shared storage");
    let ptr = src.as_ref().as_ptr();
    let egress = storage::Shared::<resident::State<'_>>::from(src);
    let bytes = buffer::Residency::resident(&egress);
    assert_eq!(dope_net::link::egress::Charge::of(&egress).resident().get(), bytes);

    let offset = data::Offset::from_len(transfer::Len::fixed::<3>());
    // SAFETY: the fresh position belongs to this unchanged twelve-byte payload.
    let tail = unsafe { egress.resume(&mut (), offset) };
    assert_eq!(tail, b"eive-echo");
    assert_eq!(tail.as_ptr(), ptr.wrapping_add(3));
}
