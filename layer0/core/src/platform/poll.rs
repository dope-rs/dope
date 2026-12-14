use crate::{Backend, Errno};
use dope_sys::io::poll;
use std::{ops::ControlFlow, time};

pub struct Wait {
    pub start: time::Instant,
    pub timeout: Option<time::Duration>,
}

impl Wait {
    pub fn millis(left: time::Duration) -> i32 {
        let partial = u128::from(!left.subsec_nanos().is_multiple_of(1_000_000));
        (left.as_millis() + partial).min(i32::MAX as u128) as i32
    }

    pub fn poll<const N: usize>(
        self,
        entries: &mut [poll::Entry<'_>; N],
    ) -> Result<ControlFlow<time::Duration>, Errno> {
        use dope_sys::io::poll::Poll as _;

        let Self { start, timeout } = self;
        let mut elapsed = if timeout.is_some() {
            start.elapsed()
        } else {
            time::Duration::ZERO
        };
        loop {
            let ms = timeout.map_or(-1, |limit| Self::millis(limit.saturating_sub(elapsed)));
            match Backend::wait::<_, Errno>(entries, ms) {
                Ok(events) if events.count() != 0 => return Ok(ControlFlow::Continue(())),
                Err(error) if !error.is_intr() => return Err(error),
                Ok(_) | Err(_) => {}
            }
            if let Some(limit) = timeout {
                elapsed = start.elapsed();
                if elapsed >= limit {
                    return Ok(ControlFlow::Break(elapsed));
                }
            }
        }
    }
}
