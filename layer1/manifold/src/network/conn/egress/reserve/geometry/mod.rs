use dope_net::link::egress::Resident;

pub(super) mod sealed;

pub trait Geometry: sealed::Slots {
    const PREFIX: Resident;

    fn resident(self) -> Resident;
}
