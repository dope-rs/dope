//! Raw application boundary. [`App`] owns complete lifecycle traversal;
//! runtime-owned session roots choose when it may run.
use std::{num::NonZero, ops::ControlFlow, pin};

use crate::driver::{life, schedule};
use o3::base::{cell::region, num::bounded};

use crate::executor;

mod app;
mod plan;
mod progress;
mod stored;

pub use app::{App, Layout};
pub use plan::{Census, Flat, Plan};
pub use progress::Progress;
pub(crate) use stored::{Backing, Stored};

/// # Safety
/// Keep admitted owner identities, presence, addresses and routes fixed through finish.
/// Neither method replaces owners or reclaims storage before native shutdown and drain.
pub unsafe trait Drain<'d>: executor::raw::App<'d> {
    fn begin(
        self: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl crate::io::Report>,
    );

    /// Reports drain work after the application's pre-park traversal.
    /// Completion does not authorize reclaiming retained native owners.
    fn progress(
        self: pin::Pin<&Self>,
        region: &region::Token<region::Identity<'d>>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()>;

    fn force(
        self: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl crate::io::Report>,
    );
}

/// One complete coordinator count classified at installation.
#[derive(Clone, Copy, Debug)]
pub enum Count {
    Bounded(bounded::raw::U32<0, { schedule::LIMIT as u32 }>),
    Excess(NonZero<usize>),
}

impl Count {
    pub const fn new(value: usize) -> Self {
        match bounded::raw::U32::from_usize(value) {
            Some(value) => Self::Bounded(value),
            None => Self::Excess(NonZero::<usize>::MIN.saturating_add(value - 1)),
        }
    }

    pub const fn get(self) -> usize {
        match self {
            Self::Bounded(value) => value.into_usize(),
            Self::Excess(value) => value.get(),
        }
    }

    pub(in crate::executor) fn admit<E>(self) -> Result<(), executor::InstallError<E>> {
        match self {
            Self::Bounded(_) => Ok(()),
            Self::Excess(count) => Err(executor::InstallError::Coordinators {
                count,
                limit: schedule::LIMIT,
            }),
        }
    }
}
