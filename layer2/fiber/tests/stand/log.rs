use dope::timer;
use dope_manifold::worker;
use dope_test::play;
use std::cell;

/// the finished jobs with their passes, and the rest after each pass
#[derive(Default)]
pub struct Log<S> {
    pub state: S,
    pass: cell::Cell<usize>,
    pub got: cell::RefCell<Vec<(u8, usize)>>,
    pub rest: cell::RefCell<Vec<timer::Span>>,
}

impl<S> Log<S> {
    pub fn done(&self, id: u8) {
        self.got.borrow_mut().push((id, self.pass.get()));
    }

    pub fn pass<'d, K: worker::Kinds<'d, worker::Zero, Host: worker::Host>>(
        &self,
        pass: usize,
        lab: &mut play::Lab<'_, 'd, K>,
    ) {
        self.pass.set(pass);
        lab.time(pass as u64 * 2);
        self.rest.borrow_mut().push(lab.pass());
    }
}
