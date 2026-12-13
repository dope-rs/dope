use dope_core::{
    Backend, Errno,
    driver::{life::domain, result::Refused, settings::Config},
    executor::Error,
};
use dope_test::{
    harness::{Native as _, scenario::process::Child},
    setup::profile,
};

mod scope;
mod sigint;

#[test]
fn reports_descriptor_limit() {
    if !Child::try_run("isolated::reports_descriptor_limit").expect("isolated process") {
        return;
    }
    let config = Config::for_profile::<profile::Datagram<2, 8>>();
    let mut place = domain::Place::default();
    Backend::try_exhaust(libc::RLIMIT_NOFILE as u8).expect("descriptor limit");
    let result = domain::Generation::try_new(config, &mut place);
    assert!(matches!(
        result,
        Err(Error::Refused(Refused::Native(cause)))
            if format!("{cause:?}").contains(&format!("{:?}", Errno::TOO_MANY_FILES))
    ));
}

#[test]
fn signal_interrupt() {
    Child::try_main::<sigint::Policy>("isolated::signal_interrupt").expect("isolated process");
}

#[test]
fn signal_scope() {
    Child::try_main::<scope::Policy>("isolated::signal_scope").expect("isolated process");
}
