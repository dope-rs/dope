use std::{mem, ops};

use crate::io::socket::option::{Mask, Set};
use dope_sys::io::socket::{
    option,
    option::{Kind, Value},
};

pub(crate) struct Cursor<'a> {
    pub(super) options: &'a Set,
    pub(super) rest: Mask,
    pub(super) next: Kind,
}

impl option::Cursor for Cursor<'_> {
    type Step = Step;

    fn pop(&mut self) -> Step {
        let kind = self.next;
        let step = match self.rest.pop_first() {
            Some(next) => {
                self.next = next.into();
                ops::ControlFlow::Continue(kind)
            }
            None => ops::ControlFlow::Break(kind),
        };
        Step {
            kind: step,
            value: self.options.value(kind),
        }
    }
}

pub(crate) struct Step {
    kind: ops::ControlFlow<Kind, Kind>,
    value: Value,
}

impl option::Step for Step {
    fn kind(&self) -> ops::ControlFlow<Kind, Kind> {
        self.kind
    }

    fn value(&self) -> &Value {
        &self.value
    }
}

const _: () = {
    assert!(mem::size_of::<Cursor<'_>>() == 2 * mem::size_of::<usize>());
    assert!(mem::size_of::<Option<Cursor<'_>>>() == mem::size_of::<Cursor<'_>>());
    assert!(mem::size_of::<Step>() == 2 * mem::size_of::<Value>());
    assert!(mem::size_of::<Option<Step>>() == mem::size_of::<Step>());
};
