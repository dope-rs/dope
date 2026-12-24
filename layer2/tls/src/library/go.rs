use crate::wire::record;
use dope::queue;
use dope_manifold::io::{self, layer};
use o3::data::bytes;

/// the output of the inner protocol, which rustls seals
pub struct Go<'a, O, C> {
    from: &'a mut crate::Library<C>,
    seen: &'a io::Seen<'a, 'a>,
    out: &'a mut O,
    /// the text of the open record
    plain: &'a mut [u8],
    text: u32,
    is_fin: bool,
    /// the key seals nothing more
    is_spent: bool,
}

/// how much of a text of `left` bytes fits into records of its own
fn fits(mut spare: usize, around: usize, left: usize) -> usize {
    let mut count = 0;
    while count < left && spare > record::MARGIN {
        use crate::wire::record::REST;
        let size = around + record::PLAIN.min(left - count);
        let size = size.min(spare - REST);
        count += size - around;
        spare -= size;
    }
    count
}

impl<'a, O, C: crate::Conn> Go<'a, O, C> {
    pub(super) const fn new(
        from: &'a mut crate::Library<C>,
        (seen, out): (&'a io::Seen<'a, 'a>, &'a mut O),
        plain: &'a mut [u8],
    ) -> Self {
        Self {
            from,
            seen,
            out,
            plain,
            text: 0,
            is_fin: false,
            is_spent: false,
        }
    }

    /// seals the open record, the next one is blank
    fn close<'w, L>(&mut self)
    where
        O: io::Out<'w, L>,
    {
        use std::mem::take;
        let text = &self.plain[..take(&mut self.text) as usize];
        self.is_spent |= self.from.seal(self.out, text).is_err();
    }
}

impl<'w, 's, L, O, C> io::Out<'s, L> for Go<'_, O, C>
where
    L: AsRef<[u8]> + Clone,
    O: io::Out<'w, L>,
    C: crate::Conn,
{
    fn space(&mut self) -> queue::Space<'_> {
        let mut most = 0;
        if self.from.owed.is_empty() {
            let spare = self.out.space().spare();
            most = spare.saturating_sub(record::MARGIN).min(record::PLAIN);
        }
        queue::Space::new(&mut self.plain[..most], &mut self.text)
    }

    fn near(&mut self, _: usize) -> queue::Space<'_> {
        io::Out::<L>::space(self)
    }

    fn send(&mut self, mut text: io::Text<'_, 's, L>) -> Result<(), io::Step> {
        if text.bytes().is_empty() {
            return Ok(());
        }
        if self.text != 0 {
            if text.copy(io::Out::<L>::space(self)).is_ok() {
                return Ok(());
            }
            self.close();
        }
        let left = text.bytes();
        let mut count = 0;
        if self.from.owed.is_empty() {
            let around = self.from.around;
            count = fits(self.out.space().spare(), around, left.len());
            if count < left.len() && self.out.widen(self.seen).is_ok() {
                count = fits(self.out.space().spare(), around, left.len());
            }
        }
        if count != 0 && self.from.seal(self.out, &left[..count]).is_err() {
            self.is_spent = true;
            return Err(io::Step::Room);
        }
        text.skip(count);
        if text.bytes().is_empty() {
            return Ok(());
        }
        Err(self.out.tide().full())
    }

    fn frame<const HEAD: usize>(
        &mut self,
        rest: &mut bytes::Rest<L>,
        most: usize,
    ) -> Result<(&mut [u8; HEAD], usize), queue::Full> {
        io::Text::Load(rest).frame(io::Out::<L>::space(self), most)
    }

    fn widen(&mut self, seen: &io::Seen<'_, '_>) -> Result<(), queue::Full> {
        self.out.widen(seen)
    }

    fn tide(&mut self) -> io::Tide {
        match self.out.tide() {
            io::Tide::Clear if self.text != 0 => io::Tide::Busy,
            tide => tide,
        }
    }

    fn fin(&mut self) {
        self.is_fin = true;
    }
}

impl<'w, 's, L, O, C> layer::Way<'s, L> for Go<'_, O, C>
where
    L: AsRef<[u8]> + Clone,
    O: io::Out<'w, L>,
    C: crate::Conn,
{
    type Error = rustls::Error;

    fn end(mut self) -> Result<layer::Went, rustls::Error> {
        let wrote = self.text != 0;
        if wrote {
            self.close();
        }
        if self.is_spent {
            return Err(rustls::Error::EncryptError);
        }
        Ok(layer::Went {
            wrote,
            fin: self.is_fin,
        })
    }
}
