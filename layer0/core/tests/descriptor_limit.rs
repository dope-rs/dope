pub mod common;

use dope_core::driver::settings::{self, Config};

use crate::common::rt::profile;

#[test]
fn reports_descriptor_limit() {
    use dope_core::{
        Errno,
        driver::{
            Seed,
            life::domain,
            result::{IoOperation, Refused},
            storage::Failure,
        },
        executor::Error,
    };
    use dope_sys::kernel::Diagnostic;

    let seed = Seed::acquire().expect("seed before descriptor limit");
    let config =
        Config::for_profile::<profile::Datagram<2, 8>>().with_domains(settings::Domain::ONE);
    let mut place = domain::Place::default();
    let limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: the initialized limit belongs to this isolated test process.
    assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limit) }, 0);
    let result = domain::Generation::try_seed(config, seed, &mut place);
    assert!(matches!(
        result,
        Err(Error::Refused(Refused::Native(Failure::Kernel { operation: IoOperation::ReactorCreate, cause })))
            if matches!(cause.cause(), Diagnostic::Setup(Errno::TOO_MANY_FILES) | Diagnostic::Fault(Errno::TOO_MANY_FILES))
    ));
}
