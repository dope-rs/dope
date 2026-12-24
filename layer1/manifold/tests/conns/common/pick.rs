use crate::common;
use dope::timer;
use dope_manifold::{conn, io, worker};
use std::marker;

/// rows that share `WINDOWS` receive buffers
pub(crate) struct Pick<P, const ROWS: u32, const WINDOWS: usize>(marker::PhantomData<P>);

impl<P, const ROWS: u32, const WINDOWS: usize> io::Pace for Pick<P, ROWS, WINDOWS> {
    const IDLE: timer::Span = timer::Span::ms(60_000);
    const WAIT: timer::Span = timer::Span::ms(5_000);
    const SEND: timer::Span = Self::READ;
}

impl<'d, P: io::Protocol<'d, Hold = ()>, const ROWS: u32, const WINDOWS: usize> conn::Kind<'d>
    for Pick<P, ROWS, WINDOWS>
where
    P::Host: worker::Host,
{
    type Protocol = P;
    type Intake = conn::Pick<ROWS, WINDOWS>;
    type Pace = Self;
    type Door = conn::Listen<'d, common::Gauge, 1>;
    const BESIDE: bool = false;
}
