use dope_core::{
    Backend, Errno,
    driver::{life::domain, result::Refused},
    executor::Error,
};
use dope_test::harness::{Native as _, scenario::process::Child};

mod scope;
mod sigint;

#[test]
fn hit_fd_limit() {
    if !Child::try_run("isolated::hit_fd_limit").expect("isolated process") {
        return;
    }
    let mut place = domain::Place::default();
    Backend::try_exhaust(libc::RLIMIT_NOFILE as u8).expect("descriptor limit");
    let result = domain::Generation::try_new(crate::common::UDP_CFG, &mut place);
    assert!(matches!(
        result,
        Err(Error::Refused(Refused::Native(cause)))
            if format!("{cause:?}").contains(&format!("{:?}", Errno::TOO_MANY_FILES))
    ));
}

#[test]
fn wait_sigint() {
    Child::try_main::<sigint::Policy>("isolated::wait_sigint").expect("isolated process");
}

#[test]
fn reuse_scope() {
    Child::try_main::<scope::Policy>("isolated::reuse_scope").expect("isolated process");
}
