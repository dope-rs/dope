/// a host with ports, `I` names one of several `P`
pub trait Ports<'d, P, I = ()> {
    fn port(&self) -> &'d P;
}
