use std::{cell::Cell, mem, ops::ControlFlow};

use dope_sys::io::socket::option::{self, Kind, Value};

pub struct Options<'a> {
    pub calls: &'a Cell<libc::c_int>,
    pub next: Kind,
    pub rest: &'a [Kind],
}

pub struct Step {
    value: Value,
    kind: ControlFlow<Kind, Kind>,
}

impl option::Cursor for Options<'_> {
    type Step = Step;

    fn pop(&mut self) -> Self::Step {
        let kind = match self.rest.split_first() {
            Some((&next, rest)) => {
                self.rest = rest;
                ControlFlow::Continue(mem::replace(&mut self.next, next))
            }
            None => ControlFlow::Break(self.next),
        };
        let value = self.calls.get();
        self.calls.set(value + 1);
        Step {
            value: Value::new(value),
            kind,
        }
    }
}

impl option::Step for Step {
    fn kind(&self) -> ControlFlow<Kind, Kind> {
        self.kind
    }

    fn value(&self) -> &Value {
        &self.value
    }
}
