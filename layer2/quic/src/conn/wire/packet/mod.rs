use crate::conn::output::{
    Activity, AmpSent,
    transmit::{Admission, packet},
};
use crate::proto::path::Peer;
use std::{net::SocketAddr, num::NonZero};
pub(crate) mod raw;

pub(crate) trait Destination: Copy {
    fn select(active: &Self, selected: Option<&Peer>) -> Self;
    fn max_payload(&self) -> NonZero<u16>;
    fn overhead(&self) -> usize;
    fn prefix(&self) -> &[u8];
    fn address(&self) -> Option<SocketAddr>;
    fn admit<P>(&self, activity: &Activity, bytes: NonZero<usize>)
    -> Result<AmpSent, Admission<P>>;
}

impl Destination for () {
    fn select(active: &Self, _: Option<&Peer>) -> Self {
        *active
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

    fn address(&self) -> Option<SocketAddr> {
        None
    }

    fn admit<P>(
        &self,
        activity: &Activity,
        bytes: NonZero<usize>,
    ) -> Result<AmpSent, Admission<P>> {
        packet::admit(activity, bytes, 0)
    }
}
