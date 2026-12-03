use dope_net::link::egress::Resident;

use crate::network::conn::egress::reserve::Entries;

pub(super) mod raw;

pub trait Geometry: raw::Slots {
    const CHECK_LANE: bool;
    const ENTRIES: Entries;
    const PREFIX: Resident;

    fn resident(self) -> Resident;
}
