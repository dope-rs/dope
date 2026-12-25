use crate::{
    ask,
    file::{
        self,
        pipe::{self, line},
        wires,
    },
};

/// where the bytes come from
pub(super) enum Side {
    Line(line::Hears),
    Disk {
        comes: Box<file::Comes>,
        _half: Option<wires::Half>,
    },
}

/// what comes in order up to its end: a file, a program's output, a socket, a QUIC stream; dropped, its peer hears it
pub struct Come(pub(super) Side);

impl Come {
    /// what comes next, lent until the next `await`, `None` behind the end; given up half-way it loses nothing
    pub fn read(&mut self) -> ask::Asked<pipe::Read<'_>> {
        pipe::Read(self).into()
    }
}

impl From<line::Hears> for Come {
    fn from(line: line::Hears) -> Self {
        Self(Side::Line(line))
    }
}

impl From<file::Comes> for Come {
    fn from(comes: file::Comes) -> Self {
        Self(Side::Disk {
            comes: comes.into(),
            _half: None,
        })
    }
}

impl From<(file::Comes, wires::Half)> for Come {
    fn from((comes, half): (file::Comes, wires::Half)) -> Self {
        Self(Side::Disk {
            comes: comes.into(),
            _half: Some(half),
        })
    }
}
