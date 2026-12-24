use crate::common;
use dope::timer;
use dope_manifold::{conn, io, worker};
use std::marker;

/// rows with buffers of their own; without `IDLE` they never time out at rest
pub(crate) struct Own<P, const IDLE: bool>(marker::PhantomData<P>);

impl<P, const IDLE: bool> io::Pace for Own<P, IDLE> {
    const IDLE: timer::Span = if IDLE {
        timer::Span::ms(60_000)
    } else {
        timer::Span::NEVER
    };
    const WAIT: timer::Span = timer::Span::ms(5_000);
    const SEND: timer::Span = Self::READ;
    const UNITS: u32 = 64;
}

impl<'d, P: io::Protocol<'d, Hold = ()>, const IDLE: bool> conn::Kind<'d> for Own<P, IDLE>
where
    P::Host: worker::Host,
{
    type Protocol = P;
    type Intake = conn::Own<1000>;
    type Pace = Self;
    type Door = conn::Listen<'d, common::Gauge, 1>;
    const BESIDE: bool = false;
}
