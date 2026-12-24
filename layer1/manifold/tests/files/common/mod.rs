mod fault;
mod host;
mod pages;
mod pool;
mod test;
mod user;

use dope::{file, timer};
use dope_manifold::desk::disk;
use dope_sys::ring;
use std::{path, rc};

pub(super) use fault::Fault;
pub(super) use host::Host;
pub(super) use pool::Pool;
pub(super) use test::Test;
pub(super) use user::User;

/// a disk with `rows` jobs at a time
pub(super) fn run<K: ring::raw::Kernel>(
    rows: u32,
    test: impl for<'r, 'd> FnOnce(&mut Test<'r, 'd, K>),
) {
    use crate::common::pages::Pages;
    use dope_manifold::desk::disk::Files;
    use dope_sys::ring::{Depth, Plan};
    use dope_test::Stock as _;
    use std::num::NonZeroU32;
    let rows = NonZeroU32::new(rows).expect("rows");
    let plan = Plan {
        entries: Depth::fixed::<4>(),
        returns: Depth::fixed::<8>(),
        files: NonZeroU32::MIN,
    };
    let pages = <Pool as Files>::room(rows).expect("disk");
    Pages(pages).open::<K, _>(&plan, |site| {
        use dope::random::{Domain, Salt, Seed};
        use dope_manifold::desk::{Desk, disk::Disk};
        let ring = site.ring;
        let salt = Salt::from_seed(&Seed::from_bytes([2; 16]), Domain::new(*b"disktest", 0));
        let mut host = Host {
            desk: Desk::open(site.seed, 1, salt, ()).0,
        };
        let jobs = ring.lease().expect("jobs");
        let pages = site.store.0.lane(ring.lease().expect("pages")).1;
        let disk = Disk::new(rows, jobs, site.bed, pages, &mut host).expect("install");
        test(&mut Test {
            ring,
            host,
            disk,
            bell: site.bell,
        });
    });
}

pub(super) const NOW: timer::Tick = dope_test::Clock::tick(0);

/// a directory of its own for a test
pub(super) fn home() -> dope_test::Dir {
    dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), "disk")
}

pub(super) fn open(path: impl AsRef<path::Path>) -> rc::Rc<file::File> {
    use std::fs::File;
    rc::Rc::new(File::open(path).expect("open").into())
}

pub(super) fn read(file: &rc::Rc<file::File>, offset: u64, most: u32) -> disk::Work {
    disk::Work::Read {
        file: file.clone(),
        offset,
        most,
    }
}
