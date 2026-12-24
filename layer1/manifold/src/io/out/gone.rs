use crate::io;
use dope::queue;
use o3::data::bytes;

/// a way out without a peer, for work that goes on after the connection
#[derive(Default)]
pub struct Gone {
    end: u32,
}

impl<'w, L> io::Out<'w, L> for Gone {
    fn space(&mut self) -> queue::Space<'_> {
        queue::Space::new(&mut [], &mut self.end)
    }

    fn near(&mut self, _: usize) -> queue::Space<'_> {
        io::Out::<L>::space(self)
    }

    fn send(&mut self, _: io::Text<'_, 'w, L>) -> Result<(), io::Step> {
        Err(io::Step::Stuck)
    }

    fn frame<const HEAD: usize>(
        &mut self,
        _: &mut bytes::Rest<L>,
        _: usize,
    ) -> Result<(&mut [u8; HEAD], usize), queue::Full> {
        Err(queue::Full)
    }

    fn tide(&mut self) -> io::Tide {
        io::Tide::Shut
    }

    fn fin(&mut self) {}
}
