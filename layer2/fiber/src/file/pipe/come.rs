use crate::file::{pipe, wires};

/// what the peer says; dropped, it is told to stop
pub struct Come {
    pub(super) side: pipe::Side,
    /// a read of a socket that is under way: it is for whoever asks next
    pub(super) read: Option<wires::Read>,
}

impl Come {
    pub(super) const fn new(side: pipe::Side) -> Self {
        Self { side, read: None }
    }

    /// all that has come, `None` behind the end; given up half-way it loses nothing
    pub const fn read(&mut self) -> pipe::Read<'_> {
        pipe::Read(self)
    }
}

impl Drop for Come {
    fn drop(&mut self) {
        match &self.side {
            pipe::Side::Line(line) => {
                use crate::file::pipe::line::Heard;
                if line.come.heard.get() == Heard::Open {
                    line.come.heard.set(Heard::Quit);
                    line.wire.wake();
                }
            }
            pipe::Side::Link(link) => link.quit(),
        }
    }
}
