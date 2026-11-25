pub mod common;

use dope_quic::runtime::mux::handler::hook::set;

use common::runtime::udp;

#[test]
fn native_datagram_custody() {
    udp::exercise::<set::On>(90);
    udp::exercise::<set::On>(2401);
}

#[test]
fn replies_resume_without_socket_observation() {
    udp::exercise::<set::Off>(90);
}
