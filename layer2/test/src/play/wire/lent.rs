use crate::play::{self, wire};
use dope::queue;
use dope_manifold::io;
use o3::data::bytes;
use std::ops;

/// a wire lent for one turn; what the turn has read is taken from the wire on drop
pub struct Lent<'w, 'd> {
    turn: io::Io<'w, 'd, Pen<'w>>,
    taken: &'w mut u32,
}

/// the way into the output buffer; every text is copied
pub struct Pen<'w>(&'w mut wire::Output);

impl<'w, 'd> Lent<'w, 'd> {
    pub(super) fn new(wire: &'w mut play::Wire<'d>) -> Self {
        let play::Wire {
            input,
            output,
            now,
            landed,
            left,
            pass,
            ..
        } = wire;
        let taken = &mut input.taken;
        let rest = &mut input.bytes[*taken as usize..];
        use dope_manifold::io::{Input, Seen};
        let turn = io::Io {
            seen: Seen {
                now: *now,
                landed: (landed != now).then_some(*landed),
                ended: input.ended,
                part: 0,
                row: 0,
                pass,
            },
            units: left,
            input: Input::new(rest, *taken),
            out: Pen(output),
        };
        Self { turn, taken }
    }
}

impl<'w, 'd> ops::Deref for Lent<'w, 'd> {
    type Target = io::Io<'w, 'd, Pen<'w>>;

    fn deref(&self) -> &Self::Target {
        &self.turn
    }
}

impl ops::DerefMut for Lent<'_, '_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.turn
    }
}

impl Drop for Lent<'_, '_> {
    fn drop(&mut self) {
        *self.taken = self.turn.input.at();
    }
}

impl Pen<'_> {
    /// free bytes, none behind an end
    pub fn space(&mut self) -> queue::Space<'_> {
        let wire::Output { bytes, end, fin } = &mut *self.0;
        let most = if *fin { *end as usize } else { bytes.len() };
        queue::Space::new(&mut bytes[..most], end)
    }

    pub const fn tide(&self) -> io::Tide {
        match &*self.0 {
            wire::Output {
                end: 0, fin: true, ..
            } => io::Tide::Shut,
            wire::Output { end: 0, .. } => io::Tide::Clear,
            _ => io::Tide::Busy,
        }
    }
}

impl<'w, L: AsRef<[u8]> + Clone> io::Out<'w, L> for Pen<'_> {
    fn space(&mut self) -> queue::Space<'_> {
        Self::space(self)
    }

    fn near(&mut self, _: usize) -> queue::Space<'_> {
        Self::space(self)
    }

    fn send(&mut self, mut text: io::Text<'_, 'w, L>) -> Result<(), io::Step> {
        text.copy(Self::space(self))
            .map_err(|_full| Self::tide(self).full())
    }

    fn frame<const HEAD: usize>(
        &mut self,
        rest: &mut bytes::Rest<L>,
        most: usize,
    ) -> Result<(&mut [u8; HEAD], usize), queue::Full> {
        io::Text::Load(rest).frame(Self::space(self), most)
    }

    fn tide(&mut self) -> io::Tide {
        Self::tide(self)
    }

    fn fin(&mut self) {
        self.0.fin = true;
    }
}
