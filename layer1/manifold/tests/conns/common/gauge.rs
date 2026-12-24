use dope_manifold::{conn, io};
use std::{cell, rc};

/// a limit that records who came and went, and reports the memory it is told to
#[derive(Clone, Default)]
pub(crate) struct Gauge {
    pub(crate) said: rc::Rc<Said>,
}

#[derive(Default)]
pub(crate) struct Said {
    pub(crate) left: cell::Cell<Option<u64>>,
    /// refuses everybody while set
    pub(crate) shut: cell::Cell<bool>,
    pub(crate) come: cell::Cell<u32>,
    pub(crate) gone: cell::RefCell<Vec<u32>>,
    /// how many had gone at each question for the memory left
    pub(crate) reads: cell::RefCell<Vec<usize>>,
}

/// the number of an accepted client
pub(crate) struct Pass(u32, rc::Rc<Said>);

impl conn::Limit for Gauge {
    type Permit = Pass;

    fn left(&mut self) -> Option<u64> {
        let gone = self.said.gone.borrow().len();
        self.said.reads.borrow_mut().push(gone);
        self.said.left.get()
    }

    fn come(&mut self, _: &io::Origin) -> Option<Pass> {
        let number = self.said.come.replace(self.said.come.get() + 1);
        (!self.said.shut.get()).then(|| Pass(number, self.said.clone()))
    }
}

impl Drop for Pass {
    fn drop(&mut self) {
        self.1.gone.borrow_mut().push(self.0);
    }
}
