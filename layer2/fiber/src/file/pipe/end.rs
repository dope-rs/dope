use crate::file::pipe::{self, line};
use dope_manifold::io;
use std::rc;

/// the end of a pipe that a protocol turns; dropped behind both ends, the stream is over
pub struct End(pub(super) rc::Rc<line::Line>);

impl End {
    /// so many bytes wait for a fiber at most
    const ROOM: usize = 1 << 16;

    /// hands over what has come, and writes what the fiber has said
    pub fn turn<'w, L, O>(
        &self,
        io: &mut io::Io<'w, '_, O>,
    ) -> (dope_manifold::io::Step, pipe::Told)
    where
        L: AsRef<[u8]> + Clone,
        O: io::Out<'w, L>,
    {
        let line::Line { come, go, wire, .. } = &*self.0;
        wire.register(io.seen.wake());
        self.hear(&mut io.input, io.seen.ended);
        let mut told = pipe::Told::default();
        if come.heard.get() == line::Heard::Quit {
            come.heard.set(line::Heard::Deaf);
            told.stop = true;
        }
        let mut message = go.message.borrow_mut();
        if let Some((bytes, at)) = &mut *message {
            use dope_manifold::io::Text;
            if let Err(step) = io.out.send(Text::Bytes(bytes, at)) {
                return (step, told);
            }
            *message = None;
            go.waker.wake();
        }
        let is_heard = matches!(come.heard.get(), line::Heard::Deaf | line::Heard::Ended);
        let step = match go.fin.get() {
            pipe::line::Fin::Lost => {
                told.reset = true;
                dope_manifold::io::Step::Close
            }
            pipe::line::Fin::Asked | pipe::line::Fin::Said if is_heard => {
                go.fin.set(pipe::line::Fin::Said);
                dope_manifold::io::Step::Close
            }
            pipe::line::Fin::Asked => {
                go.fin.set(pipe::line::Fin::Said);
                io.out.fin();
                dope_manifold::io::Step::Wait
            }
            pipe::line::Fin::Open | pipe::line::Fin::Said => dope_manifold::io::Step::Wait,
        };
        (step, told)
    }

    fn hear(&self, input: &mut io::Input<'_>, ended: bool) {
        let come = &self.0.come;
        let mut kept = come.bytes.borrow_mut();
        let is_read = come.heard.get() == line::Heard::Open;
        let mut count = input.bytes().len();
        if is_read {
            count = count.min(Self::ROOM.saturating_sub(kept.len()));
        }
        if let Some(bytes) = input.take(count)
            && is_read
            && count != 0
        {
            kept.extend_from_slice(bytes);
            come.waker.wake();
        }
        if ended && input.is_empty() && is_read {
            come.heard.set(line::Heard::Ended);
            come.waker.wake();
        }
    }

    /// the stream is lost: both halves hear it
    pub fn cut(self, code: Option<u64>) {
        self.0.stage.set(pipe::line::Stage::Cut(pipe::Cut(code)));
    }
}

impl Drop for End {
    fn drop(&mut self) {
        let line = &*self.0;
        if let pipe::line::Stage::On = line.stage.get() {
            let is_whole = line.go.fin.get() == pipe::line::Fin::Said;
            let stage = if is_whole {
                pipe::line::Stage::Over
            } else {
                pipe::line::Stage::Cut(pipe::Cut(None))
            };
            line.stage.set(stage);
        }
        line.go.message.take();
        for waker in [&line.come.waker, &line.go.waker, &line.last] {
            waker.wake();
        }
    }
}
