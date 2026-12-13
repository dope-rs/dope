use std::{mem, num};

use crate::driver::{settings, settings::errors};

/// Proven capacity of the shared descriptor and dynamic-ready arena.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub(crate) struct Ready(num::NonZero<u32>);

const _: () = {
    assert!(mem::size_of::<Ready>() == mem::size_of::<u32>());
    assert!(mem::align_of::<Ready>() == mem::align_of::<u32>());
};

impl Ready {
    pub(in crate::driver) const fn count(self) -> num::NonZero<u32> {
        self.0
    }

    pub(crate) const fn raw(self) -> u32 {
        self.0.get()
    }
}

/// Cross-field validated driver construction plan.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Plan<'a> {
    config: &'a settings::Config,
    ready: Ready,
    receivers: Ready,
}

impl<'a> Plan<'a> {
    /// Validates cross-field relationships before any driver allocation or I/O.
    pub(in crate::driver) const fn try_new(
        config: &'a settings::Config,
    ) -> Result<Self, errors::Config> {
        let files = config.file_slots().table.nonzero();
        let ready = config.schedule().ready().raw();
        let streams = config.streams().raw();
        if let Some(prefix) = files.checked_add(streams)
            && let Some(total) = prefix.checked_add(ready)
        {
            return Ok(Self {
                config,
                ready: Ready(total),
                receivers: Ready(prefix),
            });
        }
        Err(errors::Config::ReadyCapacity {
            files: files.get(),
            streams,
            ready,
            maximum: u32::MAX,
        })
    }

    pub(crate) const fn config(&self) -> &'a settings::Config {
        self.config
    }

    pub(crate) const fn receivers(self) -> u32 {
        self.receivers.raw()
    }

    pub(crate) const fn ready(self) -> Ready {
        self.ready
    }
}
