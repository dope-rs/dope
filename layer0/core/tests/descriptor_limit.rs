use dope_core::{
    Backend, Errno,
    driver::{Seed, life::domain, result::Refused, settings::Config},
    executor::Error,
};
use dope_test::{harness::Native as _, setup::profile};

#[test]
fn reports_descriptor_limit() {
    let seed = Seed::acquire().expect("seed before descriptor limit");
    let config = Config::for_profile::<profile::Datagram<2, 8>>();
    let mut place = domain::Place::default();
    Backend::try_exhaust(libc::RLIMIT_NOFILE as u8).expect("descriptor limit");
    let result = domain::Generation::try_seed(config, seed, &mut place);
    assert!(matches!(
        result,
        Err(Error::Refused(Refused::Native(cause)))
            if format!("{cause:?}").contains(&format!("{:?}", Errno::TOO_MANY_FILES))
    ));
}
