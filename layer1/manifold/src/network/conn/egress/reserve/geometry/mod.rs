use dope_net::link::egress::Resident;

use crate::network::conn::egress::reserve::Entries;

pub(super) mod sealed;

pub trait Geometry: sealed::Slots {
    const CHECK_LANE: bool;
    const ENTRIES: Entries;
    const PREFIX: Resident;

    fn resident(self) -> Resident;
}
