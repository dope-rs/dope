use o3::mem::quota;
use std::{mem, time};

use crate::{
    driver::{Local, receive, result::poll},
    ring::sealed::host,
};

const _: () = {
    assert!(
        mem::size_of::<Option<std::os::fd::OwnedFd>>()
            <= mem::size_of::<Option<std::os::fd::RawFd>>()
    );
    assert!(mem::size_of::<usize>() == mem::size_of::<u64>());
};

pub(in crate::driver) fn wait(
    local: &mut Local<'_>,
    timeout: Option<time::Duration>,
    pending: bool,
    budget: &quota::Ledger<impl Sized>,
) -> Result<(), poll::Error> {
    let owner = local.driver_ref();
    let busy = local.retry || pending || owner.has_deferred() || owner.ready().has_ready();
    local
        .backend
        .wait(timeout, busy, budget)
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
        host::release(local, token);
        count += 1;
    }
    if count != 0 {
        receive::release(driver);
    }
}
