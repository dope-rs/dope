use dope_core::driver::settings::{self, Profile, Resource, claim::Needs, errors};
use o3::buffer::resident::Domain;

pub struct DriverOnly;

impl Profile for DriverOnly {
    const QUEUES: settings::QueueLayout = settings::QueueLayout::fixed::<64, 128>();
}

impl DriverOnly {
    pub fn try_domains(tree: impl Resource) -> Result<usize, errors::Claim> {
        Needs::from_tree(&tree)?.resolve::<Self>()?;
        Ok(domains(&tree))
    }
}

pub(crate) fn domains<R: Resource>(_: &R) -> usize {
    assert!(size_of::<R::Domains>().is_multiple_of(size_of::<Domain>()));
    size_of::<R::Domains>() / size_of::<Domain>()
}
