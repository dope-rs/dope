use std::num;

use dope_sys::{Errno, kernel};

#[test]
fn errno_domain() {
    for raw in [i32::MIN, -1, 0, 1, libc::EBADF, libc::EINTR, i32::MAX] {
        let result = Errno::try_from(raw);
        if let Some(code) = num::NonZero::new(raw) {
            assert_eq!(Errno::try_from(code), result);
        }
        if raw > 0 {
            let errno = result.expect("positive errno");
            assert_eq!(errno.code().get(), raw);
            assert_eq!(Errno::from(kernel::Errno::<()>::from(errno)), errno);
        } else {
            assert_eq!(
                result,
                Err(kernel::Invalid {
                    actual: raw as libc::ssize_t,
                    minimum: 1,
                    maximum: i32::MAX as libc::ssize_t,
                })
            );
        }
    }
}
