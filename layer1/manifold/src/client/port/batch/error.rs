use dope_net::link::egress::Admission;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    Inactive,
    Admission(Admission),
}
