use std::{cell::Cell, num::NonZero};

use dope_kqueue::store::done;

pub struct Record<'a> {
    pub key: Option<NonZero<u8>>,
    pub value: u8,
    pub terminal: bool,
    pub retired: &'a Cell<u8>,
}

impl done::Event for Record<'_> {
    type Key = NonZero<u8>;

    fn token(&self) -> Option<Self::Key> {
        self.key
    }
}

impl Record<'_> {
    pub fn is_terminal(queue: &done::Queue<Record<'_>>, key: NonZero<u8>) -> bool {
        queue
            .entries()
            .into_iter()
            .any(|row| row.event.key == Some(key) && row.event.terminal)
    }
}

impl Drop for Record<'_> {
    fn drop(&mut self) {
        self.retired.set(self.retired.get() + 1);
    }
}
