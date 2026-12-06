use crate::driver::{Local, result::poll, schedule::state};
use dope_sys::{
    engine::{self, Pending as _},
    memory::{self, buffer::Access as _},
};
use std::time;

pub(in crate::driver) mod shared;

pub(in crate::driver) fn wait<'d>(
    local: &mut Local<'d>,
    work: state::Reactor<'_, 'd>,
    timeout: Option<time::Duration>,
    pending: bool,
) -> Result<(), poll::Error> {
    let owner = local.driver_ref();
    let busy = local.retry || pending || owner.has_deferred() || owner.ready().has_ready();
    // SAFETY: The lifecycle retains this driver's registered storage and branded
    // flight owners throughout maintenance and native completion processing.
    unsafe { engine::raw::Poll::wait(&mut *local.backend, work.quota, timeout, busy) }
        .map_err(poll::Error::from_backend)?;
    local.retry = false;
    Ok(())
}

pub(in crate::driver) fn reclaim(local: &mut Local<'_>, limit: usize) {
    let driver = local.driver;
    let owners = driver.owners();
    let mut count = 0;
    while count < limit {
        let Some(token) = owners.pop_returned() else {
            break;
        };
        // SAFETY: Local pairs this backend with its branded receive owners.
        // pop_returned transfers the unique slot after its last projection.
        unsafe { memory::raw::Release::release(&mut *local.backend, token) };
        count += 1;
    }
    if count != 0 {
        driver.release();
    }
}
