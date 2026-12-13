use dope_core::driver::route::{indices, table::Parts};
use o3::base::num::{Epoch, Step};

#[test]
fn native_route_encoding() {
    use dope_core::driver::route::{
        self,
        kind::{Class, Kind},
    };
    use dope_sys::io::reactor::event::kind::{self, Native};

    fn round_trip<C: kind::Flight>() {
        let epoch = Epoch::INITIAL.next().expect("second epoch");
        let parts = Parts::<route::KeyTag<17, C>>::new(indices::SlotIndex::MAX, epoch);
        let token = route::Token::from_parts(parts);
        assert_eq!(token.kind(), Ok(C::KIND));
        assert_eq!(token.slot(), indices::SlotIndex::MAX);
        assert_eq!(token.epoch(), epoch);
        match C::FLIGHT {
            Native::AcceptFd => assert_eq!(C::KIND, Kind::Accept),
            Native::SendOwned => assert_eq!(C::KIND, Kind::Send),
            native => assert_eq!(native as u8, C::KIND as u8),
        }
    }

    round_trip::<kind::Accept>();
    round_trip::<kind::AcceptFd>();
    round_trip::<kind::Poll>();
    round_trip::<kind::Recv>();
    round_trip::<kind::Send>();
    round_trip::<kind::Socket>();
    round_trip::<kind::Connect>();
    round_trip::<kind::Open>();
    round_trip::<kind::Tuning>();
    round_trip::<kind::Write>();
    round_trip::<kind::Read>();
    round_trip::<kind::Sync>();
    round_trip::<kind::SendOwned>();
}
