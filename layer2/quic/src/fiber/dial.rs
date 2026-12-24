use crate::fiber::{self, board};
use dope_fiber::notify;
use std::{cell, pin, rc, task};

type Outcome = Result<fiber::Conn, fiber::Over>;

/// one attempt at a target, and the fiber that waits for it
pub(super) struct Call {
    pub(super) target: fiber::Target,
    pub(super) number: cell::Cell<Option<u32>>,
    end: cell::RefCell<Option<Outcome>>,
    waker: notify::Waker,
}

impl Call {
    /// a connection that nobody waits for any more is closed
    pub(super) fn end(&self, end: Outcome) {
        self.end.replace(Some(end));
        self.waker.wake();
    }
}

/// an attempt; given up, its connection is given up too
#[must_use = "an operation does nothing unless it is awaited"]
pub struct Dial {
    board: rc::Rc<board::Board>,
    call: rc::Rc<Call>,
    is_begun: bool,
}

impl Dial {
    pub(super) fn new(board: rc::Rc<board::Board>, target: fiber::Target) -> Self {
        let call = Call {
            target,
            number: cell::Cell::default(),
            end: cell::RefCell::default(),
            waker: notify::Waker::new(),
        };
        Self {
            board,
            call: rc::Rc::new(call),
            is_begun: false,
        }
    }
}

impl dope_fiber::Op for Dial {
    type Output = Outcome;

    fn poll(
        self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<Self::Output> {
        use std::mem::replace;
        let this = self.get_mut();
        if !replace(&mut this.is_begun, true) {
            this.board.call(this.call.clone());
        }
        if let Some(end) = this.call.end.take() {
            return task::Poll::Ready(end);
        }
        this.call.waker.register(turn.wake());
        task::Poll::Pending
    }
}

impl Drop for Dial {
    fn drop(&mut self) {
        self.board.quit(&self.call);
    }
}
