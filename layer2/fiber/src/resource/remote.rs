use crate::{ask, resource};
use dope_manifold::{desk, log};
use std::num;

/// a server behind a pool of connections
pub trait Remote: From<ask::Handle<Self::Pool>> + Copy + 'static {
    type Config: 'static;
    type Error: From<dope::Parse>;
    type Pool: desk::Pool<Fault: From<dope_dns::Fault>>;
    type Link<'d, H, I>;
    const EACH: num::NonZeroU32 = num::NonZeroU32::MIN;
    const GROUPS: num::NonZeroU32 = num::NonZeroU32::MIN;

    fn most(config: &Self::Config) -> Option<num::NonZeroU32>;
    fn open(config: &Self::Config) -> Result<resource::Address<Self::Pool>, Self::Error>;

    fn judge<L: log::Log>(_: &Self::Config, _: &mut resource::Faults) {}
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
