use dope_net::link::egress::{Geometry, lane};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Failure {
    Tickets {
        lane: lane::Lane,
        cause: dope_net::link::egress::Tickets,
    },
    Lane {
        lane: lane::Lane,
        geometry: Geometry,
    },
    Storage {
        lane: lane::Lane,
        geometry: Geometry,
    },
}

