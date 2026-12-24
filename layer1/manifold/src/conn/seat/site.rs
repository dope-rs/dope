use crate::{
    io::{self, tcp},
    keep,
};

/// the protocol of a turn and its surroundings
pub struct Site<'t, 'd, P: io::Protocol<'d>> {
    pub(crate) protocol: &'t mut P,
    pub(crate) hold: &'t mut P::Hold,
    pub(crate) host: &'t mut P::Host,
    pub(crate) shared: &'t io::Shared<'d>,
}

impl<'d, P: io::Protocol<'d>> Site<'_, 'd, P> {
    #[inline(always)]
    pub(super) fn turn<B: tcp::Past>(
        &mut self,
        (message, work): (&mut keep::Message, &mut P::Work),
        growth: &mut u64,
        tcp: &mut tcp::Tcp<'_, 'd, P::Load, B>,
    ) -> Result<io::Said<io::Apart>, io::Cause<P::Error>> {
        let site = (&mut *self.hold, &mut *self.host);
        let said = message.run(work, self.protocol, site, tcp);
        message.far.settle(work, self.host, growth);
        let said = said.map_err(io::Cause::Protocol)?;
        Ok(said.apart())
    }
}
