use dope_core::driver::life::{creation, domain};
use dope_core::executor::{Build as _, create};
use dope_runtime::shutdown;

use crate::common::runtime::topology::PROFILE_CONFIG;

pub fn try_create(
    attempt: &mut creation::Attempt,
    pair: shutdown::Pair,
) -> Result<(domain::Generation<shutdown::Source>, shutdown::Trigger), create::Error<'_>> {
    let (source, trigger) = pair.split();
    let executor = source.try_build(attempt, PROFILE_CONFIG)?;
    Ok((executor, trigger))
}
