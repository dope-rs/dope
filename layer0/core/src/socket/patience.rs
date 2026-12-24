use crate::socket::install;
use std::time;

/// how long to retry a taken address: a killed server's sockets close late, with its ring
pub(crate) struct Patience(time::Instant);

impl Patience {
    const LIMIT: time::Duration = time::Duration::from_secs(5);
    const STEP: time::Duration = time::Duration::from_millis(10);

    pub(crate) fn new() -> Self {
        Self(time::Instant::now())
    }

    /// waits a moment if the address is taken; returns any other cause, and a taken one past the limit
    pub(crate) fn wait(&self, cause: install::Error) -> Result<(), install::Error> {
        use dope_sys::socket::addr::Bind;
        use std::thread::sleep;
        let spent = self.0.elapsed();
        if cause != install::Error::Bind(Bind::Taken) || spent > Self::LIMIT {
            return Err(cause);
        }
        sleep(Self::STEP.max(spent / 4));
        Ok(())
    }
}
