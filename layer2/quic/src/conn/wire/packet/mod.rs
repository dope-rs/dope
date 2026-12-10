use crate::conn::output::{
    Activity, AmpSent,
    transmit::{Admission, packet},
};
use crate::proto::path::Peer;
use std::num::NonZero;
pub(crate) mod raw;

pub(crate) trait Destination: Sized {
    fn routed(peer: &Peer) -> Option<Self>;
    fn max_payload(&self) -> NonZero<u16>;
    fn overhead(&self) -> usize;
    fn prefix(&self) -> &[u8];
    fn admit<P>(&self, activity: &Activity, bytes: NonZero<usize>)
    -> Result<AmpSent, Admission<P>>;
}

impl Destination for () {
    fn routed(_: &Peer) -> Option<Self> {
        None
    }

    fn max_payload(&self) -> NonZero<u16> {
        NonZero::<u16>::MAX
    }

    fn overhead(&self) -> usize {
        0
    }

    fn prefix(&self) -> &[u8] {
        &[]
    }

    fn admit<P>(
        &self,
        activity: &Activity,
        bytes: NonZero<usize>,
    ) -> Result<AmpSent, Admission<P>> {
        packet::admit(activity, bytes, 0)
    }
}
