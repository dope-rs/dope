use crate::io;
use dope::queue;
use o3::data::bytes;

/// the way out for a layer whose input lies elsewhere and lives shorter
pub struct Aside<'a, O>(pub &'a mut O);

impl<'f, 'w, L, O> io::Out<'f, L> for Aside<'_, O>
where
    L: AsRef<[u8]> + Clone,
    O: io::Out<'w, L>,
{
    fn space(&mut self) -> queue::Space<'_> {
        self.0.space()
    }

    fn near(&mut self, most: usize) -> queue::Space<'_> {
        self.0.near(most)
    }

    fn widen(&mut self, seen: &io::Seen<'_, '_>) -> Result<(), queue::Full> {
        self.0.widen(seen)
    }

    fn send(&mut self, text: io::Text<'_, 'f, L>) -> Result<(), io::Step> {
        match text {
            io::Text::Load(rest) => self.0.send(io::Text::Load(rest)),
            io::Text::Bytes(bytes, from) => self.0.send(io::Text::Bytes(bytes, from)),
            io::Text::Came(input, left) => {
                let said = io::Text::<L>::Came(input, left).copy(self.0.space());
                said.map_err(|_full| self.0.tide().full())
            }
        }
    }

    fn frame<const HEAD: usize>(
        &mut self,
        rest: &mut bytes::Rest<L>,
        most: usize,
    ) -> Result<(&mut [u8; HEAD], usize), queue::Full> {
        self.0.frame(rest, most)
    }

    fn tide(&mut self) -> io::Tide {
        self.0.tide()
    }

    fn fin(&mut self) {
        self.0.fin();
    }
}
