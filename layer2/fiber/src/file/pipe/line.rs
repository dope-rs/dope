use crate::{file::pipe, notify};
use std::{cell, rc, task};

/// how far the peer's half is
#[derive(Clone, Copy, Default, Eq, PartialEq)]
pub(super) enum Heard {
    #[default]
    Open,
    /// nobody reads any more, and the peer does not know it
    Quit,
    Deaf,
    Ended,
}

/// how far our own half is
#[derive(Clone, Copy, Default, Eq, PartialEq)]
pub(super) enum Fin {
    #[default]
    Open,
    Asked,
    Said,
    /// given up behind a message without an end: it must not look whole
    Lost,
}

/// what has come and nobody has read
#[derive(Default)]
pub(super) struct Come {
    pub(super) bytes: cell::RefCell<Vec<u8>>,
    pub(super) heard: cell::Cell<Heard>,
    pub(super) waker: notify::Waker,
}

/// a message on its way, and how much of it is out
type Message = (Vec<u8>, usize);

#[derive(Default)]
pub(super) struct Go {
    pub(super) message: cell::RefCell<Option<Message>>,
    pub(super) has_said: cell::Cell<bool>,
    pub(super) fin: cell::Cell<Fin>,
    pub(super) waker: notify::Waker,
}

#[derive(Clone, Copy, Default)]
pub(super) enum Stage {
    #[default]
    On,
    /// both halves are whole here and there
    Over,
    Cut(pipe::Cut),
}

/// what both ends of a pipe look at
#[derive(Default)]
pub(super) struct Line {
    pub(super) come: Come,
    pub(super) go: Go,
    pub(super) stage: cell::Cell<Stage>,
    /// whoever waits for the end of both halves
    pub(super) last: notify::Waker,
    pub(super) wire: notify::Waker,
}

impl Line {
    fn cut(&self) -> Result<(), pipe::Cut> {
        match self.stage.get() {
            Stage::Cut(cut) => Err(cut),
            Stage::On | Stage::Over => Ok(()),
        }
    }

    pub(super) fn read(
        &self,
        turn: &crate::Turn<'_>,
    ) -> task::Poll<Result<Option<Vec<u8>>, pipe::Cut>> {
        let bytes = self.come.bytes.take();
        if !bytes.is_empty() {
            self.wire.wake();
            return task::Poll::Ready(Ok(Some(bytes)));
        }
        if self.come.heard.get() == Heard::Ended {
            return task::Poll::Ready(Ok(None));
        }
        self.cut()?;
        self.come.waker.register(turn.wake());
        task::Poll::Pending
    }

    /// whether the message before is out
    pub(super) fn ready(&self, turn: &crate::Turn<'_>) -> task::Poll<Result<(), pipe::Cut>> {
        self.cut()?;
        if self.go.message.borrow().is_none() {
            return task::Poll::Ready(Ok(()));
        }
        self.go.waker.register(turn.wake());
        task::Poll::Pending
    }

    pub(super) fn say(&self, bytes: Vec<u8>) {
        self.go.message.replace(Some((bytes, 0)));
        self.go.has_said.set(true);
        self.wire.wake();
    }

    pub(super) fn end(&self, fin: Fin) {
        if self.go.fin.get() == Fin::Open {
            self.go.fin.set(fin);
            self.wire.wake();
        }
    }
}

/// the half that is heard; dropped, the peer is told to stop
pub(super) struct Hears(pub(super) rc::Rc<Line>);

impl Drop for Hears {
    fn drop(&mut self) {
        let Line { come, wire, .. } = &*self.0;
        if come.heard.get() == Heard::Open {
            come.heard.set(Heard::Quit);
            wire.wake();
        }
    }
}

/// the half that is spoken; dropped without its end behind a message, it is taken back
pub(super) struct Speaks(pub(super) rc::Rc<Line>);

impl Drop for Speaks {
    fn drop(&mut self) {
        // a stream that was never answered is refused with an empty end
        self.0.end(if self.0.go.has_said.get() {
            Fin::Lost
        } else {
            Fin::Asked
        });
    }
}
