use crate::{ask, resource};
use dope_manifold::{desk, io::layer, log};
use std::num;

pub(crate) mod far;
pub(crate) mod gives;
pub(crate) mod over;
pub(crate) mod reach;

/// a server behind a pool of connections
pub trait Remote: From<ask::Handle<Self::Pool>> + Copy + 'static {
    type Config: 'static;
    type Error: From<dope::Parse>;
    type Pool: desk::Pool<Fault: From<dope_dns::Fault>>;
    /// a connection over the TLS `T`
    type Link<'d, H, I, T: layer::Client>;
    const EACH: num::NonZeroU32 = num::NonZeroU32::MIN;
    const GROUPS: num::NonZeroU32 = num::NonZeroU32::MIN;

    fn most(config: &Self::Config) -> Option<num::NonZeroU32>;
    fn open<T: layer::Client>(
        config: &Self::Config,
    ) -> Result<resource::Address<Self::Pool, T>, Self::Error>;

    /// what is wrong with it before anything runs, over the same TLS
    fn judge<T: layer::Client, L: log::Log>(_: &Self::Config, _: &mut resource::Faults) {}
}

/// connections of the first group on one worker
pub(super) fn first<R: Remote>(config: &R::Config, share: dope_runtime::Share) -> num::NonZeroU32 {
    use dope_manifold::desk::LANES;
    let Some(most) = R::most(config) else {
        return R::EACH;
    };
    let own = share.of(most.get() as usize).len() as u32;
    let hold = LANES.saturating_sub(R::GROUPS.get() - 1);
    num::NonZeroU32::new(own.min(hold)).unwrap_or(num::NonZeroU32::MIN)
}

/// and one for each further group
pub(super) fn all<R: Remote>(first: num::NonZeroU32) -> num::NonZeroU32 {
    first.saturating_add(R::GROUPS.get() - 1)
}
