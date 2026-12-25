use crate::file::{
    self,
    pipe::{self, line},
    wires,
};
use dope_manifold::io;
use o3::data::bytes;
use std::{borrow, task};

/// where the bytes go
enum Side {
    /// into the output of the connection that the fiber serves; what has found no room there
    Here(bytes::Rest<Vec<u8>>),
    Line(line::Speaks),
    Link {
        goes: Box<file::Goes>,
        _half: wires::Half,
    },
    Stage(Box<file::Stage>),
}

/// what goes in order up to its end; dropped before that, a file was never there and a QUIC stream is taken back
pub struct Out(Side);

impl Out {
    /// the output of the connection that this fiber serves; its protocol says its end
    pub fn here() -> Self {
        Self(Side::Here(Vec::new().into()))
    }

    /// a message behind the one before; given up, it goes on whole with the next one if it has begun, else it is not sent
    pub fn send<'b>(&mut self, bytes: impl Into<borrow::Cow<'b, [u8]>>) -> pipe::Say<'_> {
        let bytes = self.lay(bytes.into());
        pipe::Say { out: self, bytes }
    }

    /// what can be laid down in this turn needs no memory of its own
    fn lay(&mut self, bytes: borrow::Cow<'_, [u8]>) -> Option<Vec<u8>> {
        let is_laid = match &mut self.0 {
            Side::Here(rest) if rest.as_ref().is_empty() => crate::Turn::space(|space, _seen| {
                let count = space.pour(&bytes);
                rest.put(&bytes[count..]);
            }),
            Side::Stage(stage) => crate::Turn::space(|_space, seen| stage.take(&bytes, seen)),
            _ => None,
        };
        is_laid.is_none().then(|| bytes.into_owned())
    }

    /// whether the message before is out
    pub(super) fn ready(
        &mut self,
        turn: &mut crate::Turn<'_>,
    ) -> task::Poll<Result<(), pipe::Cut>> {
        match &mut self.0 {
            Side::Here(rest) => {
                use dope_manifold::io::Tide;
                let count = turn.io.space.pour(rest.as_ref());
                rest.take(count);
                if rest.as_ref().is_empty() {
                    return task::Poll::Ready(Ok(()));
                }
                if turn.io.space.spare() == 0 && turn.io.tide() == Tide::Shut {
                    return task::Poll::Ready(Err(pipe::Cut::Lost));
                }
                turn.io.full();
                task::Poll::Pending
            }
            Side::Line(line) => line.0.ready(turn),
            Side::Link { goes, .. } => goes.poll(turn).map_err(pipe::Cut::File),
            Side::Stage(stage) => stage.poll(turn).map_err(pipe::Cut::File),
        }
    }

    /// a message behind all others, which are out
    pub(super) fn start(&mut self, bytes: Vec<u8>, seen: &io::Seen<'_, '_>) {
        match &mut self.0 {
            Side::Here(rest) => rest.put(&bytes),
            Side::Line(line) => line.0.say(bytes),
            Side::Link { goes, .. } => goes.start(bytes, None),
            Side::Stage(stage) => stage.take(&bytes, seen),
        }
    }

    /// whether a connection sends what is said, and no fiber has to stay for it
    pub(super) const fn is_far(&self) -> bool {
        matches!(self.0, Side::Line(_))
    }

    /// the room for one message, for a machine that is polled by hand
    pub fn room<'a, 't>(
        &'a mut self,
        turn: &mut crate::Turn<'t>,
    ) -> task::Poll<Result<pipe::Room<'a, 't>, pipe::Cut>> {
        use std::task::ready;
        ready!(self.ready(turn))?;
        let seen = turn.seen;
        task::Poll::Ready(Ok(pipe::Room { out: self, seen }))
    }

    /// the end; awaited, a file lies on the disk under its name, a QUIC peer has all, of a socket the kernel has it
    pub fn finish(self) -> impl crate::Op<Output = Result<(), pipe::Cut>> {
        if let Side::Line(line) = &self.0 {
            use crate::file::pipe::line::Fin;
            line.0.end(Fin::Asked);
        }
        self.over()
    }

    #[dope_gen::fiber(crate = crate)]
    async fn over(mut self) -> Result<(), pipe::Cut> {
        if let Side::Line(line) = &self.0 {
            use crate::file::pipe::over::Over;
            return Over(line.0.clone()).await;
        }
        let out = &mut self;
        pipe::Say { out, bytes: None }.await?;
        match self.0 {
            Side::Stage(stage) => Ok(stage.publish().await?),
            _ => Ok(()),
        }
    }
}

impl From<line::Speaks> for Out {
    fn from(line: line::Speaks) -> Self {
        Self(Side::Line(line))
    }
}

impl From<(file::Goes, wires::Half)> for Out {
    fn from((goes, _half): (file::Goes, wires::Half)) -> Self {
        Self(Side::Link {
            goes: goes.into(),
            _half,
        })
    }
}

impl From<file::Stage> for Out {
    fn from(stage: file::Stage) -> Self {
        Self(Side::Stage(stage.into()))
    }
}
