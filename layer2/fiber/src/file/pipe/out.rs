use crate::file::{pipe, wires};
use std::task;

/// what we say; dropped without its end behind a message, it is taken back
pub struct Out {
    side: pipe::Side,
    /// a message that a socket has not whole
    go: Option<wires::Go>,
}

impl Out {
    pub(super) const fn new(side: pipe::Side) -> Self {
        Self { side, go: None }
    }

    /// one message on its way, which the next one waits for
    pub const fn send<'a>(&'a mut self, bytes: &'a [u8]) -> pipe::Say<'a> {
        pipe::Say {
            out: self,
            bytes: Some(bytes),
        }
    }

    /// whether there is room for a message; a socket gets the rest of the last one meanwhile
    pub fn poll_ready(&mut self, turn: &mut crate::Turn<'_>) -> task::Poll<Result<(), pipe::Cut>> {
        match &self.side {
            pipe::Side::Line(line) => line.ready(turn),
            pipe::Side::Link(link) => {
                if let Some(go) = &mut self.go {
                    use std::task::ready;
                    ready!(go.poll(link, turn)).map_err(|_lost| pipe::Cut(None))?;
                    self.go = None;
                }
                task::Poll::Ready(Ok(()))
            }
        }
    }

    /// a message, behind a `poll_ready` that has found room
    pub fn start(&mut self, bytes: Vec<u8>) {
        match &self.side {
            pipe::Side::Line(line) => line.say(bytes),
            pipe::Side::Link(_) => self.go = Some(wires::Go::new(bytes)),
        }
    }

    /// whether a connection sends what is said, and no fiber has to stay for it
    pub(super) const fn is_far(&self) -> bool {
        matches!(self.side, pipe::Side::Line(_))
    }

    /// the end; awaited, the peer has all of it, and has ended too
    pub fn finish(self) -> pipe::Over {
        match &self.side {
            pipe::Side::Line(line) => {
                line.go.fin.set(pipe::line::Fin::Asked);
                line.wire.wake();
                pipe::Over(Some(line.clone()))
            }
            pipe::Side::Link(_) => pipe::Over(None),
        }
    }
}

impl Drop for Out {
    fn drop(&mut self) {
        match &self.side {
            pipe::Side::Line(line) => {
                if line.go.fin.get() == pipe::line::Fin::Open {
                    // a stream that was never answered is refused with an empty end
                    let fin = if line.go.has_said.get() {
                        pipe::line::Fin::Lost
                    } else {
                        pipe::line::Fin::Asked
                    };
                    line.go.fin.set(fin);
                    line.wire.wake();
                }
            }
            pipe::Side::Link(link) => link.finish(),
        }
    }
}
