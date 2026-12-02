use crate::conn::stream::state::streams;
use crate::wire::{
    stream::{Direction, Id},
    varint,
};
use crate::{conn, stream};

pub(in crate::conn) mod control;
pub(in crate::conn) mod credits;
mod state;
mod update;

pub(in crate::conn) use state::State;

#[derive(Clone, Copy)]
#[repr(transparent)]
pub(in crate::conn) struct Limits([varint::VarInt; 3]);

impl Limits {
    pub(in crate::conn) const fn new(values: [varint::VarInt; 3]) -> Self {
        Self(values)
    }

    pub(in crate::conn) const fn credit(self, stream: streams::Relative) -> varint::VarInt {
        match (stream.direction(), stream.is_local()) {
            (Direction::Uni, true) => varint::VarInt::ZERO,
            (Direction::Uni, false) => self.0[2],
            (Direction::Bidi, true) => self.0[0],
            (Direction::Bidi, false) => self.0[1],
        }
    }
}

const _: () = {
    assert!(core::mem::size_of::<Limits>() == 3 * core::mem::size_of::<varint::VarInt>());
    assert!(core::mem::align_of::<Limits>() == core::mem::align_of::<varint::VarInt>());
};

impl<'d, B: stream::Recv> conn::stream::State<'d, B> {
    pub(in crate::conn) fn finish_receive<const CONNECTION: bool>(
        &mut self,
        free: u64,
        retired: Option<Id>,
        ctrl: &mut conn::output::control::Pending,
    ) {
        if CONNECTION && free != 0 {
            self.receive.connection_window.release(free);
        }
        if let Some(id) = retired {
            self.close_recv(id, ctrl);
        }
    }
}

const _: () = assert!(usize::BITS <= u64::BITS);
