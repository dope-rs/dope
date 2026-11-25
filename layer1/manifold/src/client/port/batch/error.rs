
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    Inactive,
    Admission(dope_net::link::egress::Admission),
}
