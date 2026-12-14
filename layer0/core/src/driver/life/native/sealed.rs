use std::mem;

use crate::{
    driver::{Local, receive},
    ring::sealed::host,
};

const _: () = {
    assert!(
        mem::size_of::<Option<std::os::fd::OwnedFd>>()
            <= mem::size_of::<Option<std::os::fd::RawFd>>()
    );
    assert!(mem::size_of::<usize>() == mem::size_of::<u64>());
};

pub(in crate::driver) fn reclaim(local: &mut Local<'_>, limit: usize) -> usize {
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
    count
}
