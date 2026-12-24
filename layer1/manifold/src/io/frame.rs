use crate::io;
use dope::queue;
use o3::data::bytes;

/// one frame of a layered protocol, `HEAD` and `TAIL` bytes around what is written to it
pub struct Frame<'a, O, const HEAD: usize, const TAIL: usize> {
    out: &'a mut O,
    /// where its body lies
    lead: u32,
    most: u32,
    end: u32,
    fin: bool,
}

impl<'a, O, const HEAD: usize, const TAIL: usize> Frame<'a, O, HEAD, TAIL> {
    pub fn new<'w, L>(out: &'a mut O, most: usize) -> Self
    where
        O: io::Out<'w, L>,
    {
        Self::behind(out, most, (HEAD, HEAD))
    }

    /// one whose head has at most `head` bytes and probably `lead`, for `close`
    pub fn behind<'w, L>(out: &'a mut O, most: usize, (lead, head): (usize, usize)) -> Self
    where
        O: io::Out<'w, L>,
    {
        let room = out.space().spare().saturating_sub(head + TAIL);
        Self {
            out,
            lead: lead.min(head) as u32,
            most: most.min(room) as u32,
            end: 0,
            fin: false,
        }
    }

    /// how much is written to it
    pub const fn size(&self) -> usize {
        self.end as usize
    }

    /// whether the inner side called `fin`
    pub const fn is_fin(&self) -> bool {
        self.fin
    }

    /// the written frame: head, body, tail; `None` if nothing was written
    pub fn seal<'w, L>(self) -> Option<(&'a mut [u8; HEAD], &'a mut [u8], &'a mut [u8; TAIL])>
    where
        O: io::Out<'w, L>,
    {
        if self.end == 0 {
            return None;
        }
        let size = HEAD + self.end as usize + TAIL;
        let bytes = self.out.space().cut(size).ok()?;
        let (head, rest) = bytes.split_first_chunk_mut()?;
        let (body, tail) = rest.split_last_chunk_mut()?;
        Some((head, body, tail))
    }

    /// puts this head and tail around it; the body moves if the head is not as long as was foretold
    pub fn close<'w, L>(self, head: &[u8], tail: &[u8]) -> Result<(), queue::Full>
    where
        O: io::Out<'w, L>,
    {
        let (lead, size) = (self.lead as usize, self.size());
        let mut space = self.out.space();
        let (end, all) = (head.len() + size, head.len() + size + tail.len());
        if space.spare() < all {
            return Err(queue::Full);
        }
        if head.len() != lead {
            let free = space.lend().rest();
            free.copy_within(lead..lead + size, head.len());
        }
        let text = space.cut(all)?;
        text[..head.len()].copy_from_slice(head);
        text[end..].copy_from_slice(tail);
        Ok(())
    }
}

impl<'f, 'w, L, O, const HEAD: usize, const TAIL: usize> io::Out<'f, L> for Frame<'_, O, HEAD, TAIL>
where
    L: AsRef<[u8]> + Clone,
    O: io::Out<'w, L>,
{
    fn space(&mut self) -> queue::Space<'_> {
        let space = self.out.space();
        space.within(self.lead as usize, self.most, &mut self.end)
    }

    fn near(&mut self, _: usize) -> queue::Space<'_> {
        io::Out::<'f, L>::space(self)
    }

    fn send(&mut self, mut text: io::Text<'_, 'f, L>) -> Result<(), io::Step> {
        let said = text.copy(io::Out::<'f, L>::space(self));
        said.map_err(|_full| io::Out::<'f, L>::tide(self).full())
    }

    fn frame<const H: usize>(
        &mut self,
        rest: &mut bytes::Rest<L>,
        most: usize,
    ) -> Result<(&mut [u8; H], usize), queue::Full> {
        io::Text::Load(rest).frame(io::Out::<'f, L>::space(self), most)
    }

    fn tide(&mut self) -> io::Tide {
        match self.out.tide() {
            io::Tide::Clear if self.end != 0 => io::Tide::Busy,
            tide => tide,
        }
    }

    fn fin(&mut self) {
        self.fin = true;
    }
}
