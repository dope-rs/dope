use dope_sys::kernel::errno;

use crate::Backend;

impl errno::Source for Backend {
    fn clear() {
        unsafe { libc::__errno_location().write(0) }
    }
}
