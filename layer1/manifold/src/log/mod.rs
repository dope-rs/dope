//! log lines go to the `Logger` at the root of your crate
//!
//! ```
//! use dope_manifold::log;
//!
//! type Logger = log::Stderr;
//!
//! fn main() {
//!     log::warn!("the disk is {} % full", 93);
//! }
//! ```

use std::{fmt, ops};

mod lines;

pub use crate::{error, info, warn};

#[diagnostic::on_unimplemented(
    message = "`{Self}` is no log, so `log::error!` does not know where to write",
    note = "`log::error!` writes to the `Logger` at the root of your crate: `type Logger = log::Stderr;`"
)]
pub trait Log: 'static {
    fn error(text: fmt::Arguments<'_>);
    fn warn(text: fmt::Arguments<'_>);
    fn info(text: fmt::Arguments<'_>);
    /// called on every pass, `Break` once nothing is left to write
    fn flush() -> ops::ControlFlow<()> {
        ops::ControlFlow::Break(())
    }
}

impl Log for () {
    #[inline]
    fn error(_: fmt::Arguments<'_>) {}

    #[inline]
    fn warn(_: fmt::Arguments<'_>) {}

    #[inline]
    fn info(_: fmt::Arguments<'_>) {}
}

pub enum Stderr {}

impl Stderr {
    /// a line as it is, written at once if `now`, else on the next pass
    pub fn line(bytes: &[u8], now: bool) {
        use lines::add;
        add(|lines| lines.copy(bytes), now, bytes.len() + 1);
    }
}

impl Log for Stderr {
    #[cold]
    fn error(text: fmt::Arguments<'_>) {
        lines::say("ERROR", text, true);
    }

    #[cold]
    fn warn(text: fmt::Arguments<'_>) {
        lines::say(" WARN", text, true);
    }

    fn info(text: fmt::Arguments<'_>) {
        lines::say(" INFO", text, false);
    }

    fn flush() -> ops::ControlFlow<()> {
        use lines::flush;
        flush()
    }
}

/// logs an error; [`log`](crate::log) names the `Logger` it needs
#[expect(clippy::crate_in_macro_def)]
#[macro_export]
macro_rules! error {
    ($($text:tt)+) => {
        ({
            #[allow(unused_imports)]
            use crate::*;
            <Logger as $crate::log::Log>::error
        })(::core::format_args!($($text)+))
    };
}

/// logs a warning; [`log`](crate::log) names the `Logger` it needs
#[expect(clippy::crate_in_macro_def)]
#[macro_export]
macro_rules! warn {
    ($($text:tt)+) => {
        ({
            #[allow(unused_imports)]
            use crate::*;
            <Logger as $crate::log::Log>::warn
        })(::core::format_args!($($text)+))
    };
}

/// logs a line; [`log`](crate::log) names the `Logger` it needs
#[expect(clippy::crate_in_macro_def)]
#[macro_export]
macro_rules! info {
    ($($text:tt)+) => {
        ({
            #[allow(unused_imports)]
            use crate::*;
            <Logger as $crate::log::Log>::info
        })(::core::format_args!($($text)+))
    };
}
