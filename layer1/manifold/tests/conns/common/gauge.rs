use dope_manifold::{conn, io};
use std::{cell, rc};

/// a limit that records who came and went
#[derive(Clone, Default)]
pub(crate) struct Gauge {
    pub(crate) said: rc::Rc<Said>,
}

#[derive(Default)]
pub(crate) struct Said {
    /// refuses everybody while set
    pub(crate) shut: cell::Cell<bool>,
    pub(crate) come: cell::Cell<u32>,
    pub(crate) gone: cell::RefCell<Vec<u32>>,
}

/// the number of an accepted client
pub(crate) struct Pass(u32, rc::Rc<Said>);

impl conn::Limit for Gauge {
    type Permit = Pass;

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
