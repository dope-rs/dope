use crate::{
    io::{self, tcp},
    keep,
};
use o3::data::bytes;

/// the protocol of a turn and its surroundings
pub struct Site<'t, 'd, P: io::Protocol<'d>> {
    pub(crate) protocol: &'t mut P,
    pub(crate) hold: &'t mut P::Hold,
    pub(crate) host: &'t mut P::Host,
    pub(crate) shared: &'t io::Pass<'d>,
}

/// how a turn ended, how far its input is read, and the body that goes out as it is
type Done<'d, P> = (
    Result<keep::Said, io::Cause<<P as io::Protocol<'d>>::Error>>,
    u32,
    Option<bytes::Rest<<P as io::Protocol<'d>>::Load>>,
);

impl<'d, P: io::Protocol<'d>> Site<'_, 'd, P> {
    #[inline(always)]
    pub(super) fn turn<A: io::Pace, B: tcp::Past>(
        &mut self,
        (message, work): (&mut keep::Message, &mut P::Work),
        (seen, mut input): (io::Seen<'_, 'd>, io::Input<'_>),
        past: B,
    ) -> Done<'d, P> {
        use crate::io::{
            Io, Units,
            tcp::{More, Tcp},
        };
        let mut visit = Io {
            seen,
            units: &mut Units::new(A::UNITS),
            input: input.lend(),
            out: Tcp::new(past),
        };
        let site = (&mut *self.hold, &mut *self.host);
        let said = message.run(work, self.protocol, site, &mut visit);
        message.far.settle(work, self.host, &visit.seen);
        let said = said.map_err(io::Cause::Protocol);
        (said, visit.input.at(), visit.out.more.and_then(More::load))
    }
}
