use dope_manifold::log;
use std::{cell, fmt, ops};

thread_local! {
    static SAID: cell::RefCell<Vec<String>> = const { cell::RefCell::new(Vec::new()) };
    static LEFT: cell::Cell<bool> = const { cell::Cell::new(false) };
}

/// a log kept in the thread of its test
pub enum Told {}

impl Told {
    /// takes the lines logged since the last call, each after its level
    pub fn said() -> Vec<String> {
        SAID.take()
    }

    /// makes `flush` report unwritten lines
    pub fn left(is_left: bool) {
        LEFT.set(is_left);
    }

    fn say(level: &str, text: fmt::Arguments<'_>) {
        SAID.with_borrow_mut(|said| said.push(format!("{level} {text}")));
    }
}

impl log::Log for Told {
    fn error(text: fmt::Arguments<'_>) {
        Self::say("error", text);
    }

    fn warn(text: fmt::Arguments<'_>) {
        Self::say("warn", text);
    }

    fn info(text: fmt::Arguments<'_>) {
        Self::say("info", text);
    }

    fn flush() -> ops::ControlFlow<()> {
        if LEFT.get() {
            ops::ControlFlow::Continue(())
        } else {
            ops::ControlFlow::Break(())
        }
    }
}
