use crate::io;
use dope::queue;
use o3::data::bytes::write;
use std::marker;

/// the free output space of one turn
pub struct Space<'a, B> {
    out: queue::Space<'a>,
    /// written before this turn
    from: u32,
    busy: Option<io::Why>,
    turn: marker::PhantomData<fn(B) -> B>,
}

impl<'a, B> Space<'a, B> {
    /// `place` is written up to `end`
    pub fn new(place: &'a mut [u8], end: &'a mut u32) -> Self {
        Self::over(queue::Space::new(place, end), 0, None)
    }

    #[inline(always)]
    pub(crate) const fn over(out: queue::Space<'a>, from: u32, busy: Option<io::Why>) -> Self {
        Self {
            out,
            from,
            busy,
            turn: marker::PhantomData,
        }
    }

    const fn is_blank(&self) -> bool {
        self.out.count() == self.from
    }

    pub fn within(self, skip: usize, end: &'a mut u32, most: u32) -> Self {
        let busy = self.busy.or((!self.is_blank()).then_some(io::Why::Room));
        Self::over(self.out.within(skip, most, end), 0, busy)
    }

    pub fn frame<const HEAD: usize>(
        mut self,
        most: usize,
    ) -> Result<(&'a mut [u8; HEAD], &'a mut [u8]), io::Stall<B>> {
        let count = self.left().saturating_sub(HEAD).min(most);
        let stall = self.stall();
        if count == 0 {
            return Err(stall);
        }
        let place = self.cut(HEAD + count)?;
        place.split_first_chunk_mut().ok_or(stall)
    }

    /// takes the next `count` bytes; they will be sent
    pub fn cut(&mut self, count: usize) -> Result<&'a mut [u8], io::Stall<B>> {
        use dope_sys::ring::Full;
        let place = self.out.cut(count);
        place.map_err(|Full| self.stall())
    }

    pub fn busy(self) -> Self {
        Self {
            busy: Some(io::Why::Room),
            ..self
        }
    }

    pub const fn is_sent(&self) -> bool {
        self.busy.is_none() && self.is_blank()
    }

    pub const fn left(&self) -> usize {
        self.out.spare()
    }

    pub fn fits(&self, count: u32) -> Result<(), io::Stall<B>> {
        if count as usize > self.left() {
            return Err(self.stall());
        }
        Ok(())
    }

    fn stall(&self) -> io::Stall<B> {
        io::Stall::new(match self.busy {
            Some(why) => why,
            None if self.is_blank() => io::Why::Never,
            None => io::Why::Room,
        })
    }

    pub fn put(&mut self, bytes: &[u8]) -> Result<(), io::Stall<B>> {
        self.cut(bytes.len())?.copy_from_slice(bytes);
        Ok(())
    }

    pub fn pour(&mut self, bytes: &[u8]) -> Result<usize, io::Stall<B>> {
        let count = self.left().min(bytes.len());
        if count == 0 && !bytes.is_empty() {
            return Err(self.stall());
        }
        self.put(&bytes[..count])?;
        Ok(count)
    }

    #[inline]
    pub const fn lend(&mut self) -> Space<'_, B> {
        Space {
            out: self.out.lend(),
            from: self.from,
            busy: self.busy,
            turn: marker::PhantomData,
        }
    }

    /// all free bytes; only what `cut` takes afterwards is sent
    pub const fn rest(&mut self) -> &mut [u8] {
        self.out.lend().rest()
    }

    /// limits it to the next `count` bytes
    pub fn most(self, count: usize) -> Self {
        let out = self.out.most(count);
        Self { out, ..self }
    }

    /// sent when finished
    #[inline(always)]
    pub const fn text(self) -> write::Spill<'a> {
        self.out.text()
    }

    /// sent when kept
    pub const fn window(self) -> write::Window<'a> {
        self.out.window()
    }

    pub fn apart(self) -> Space<'a, io::Apart> {
        Space {
            out: self.out,
            from: self.from,
            busy: self.busy,
            turn: marker::PhantomData,
        }
    }
}

impl<'r, B> io::Room<'r> for Space<'r, B> {
    type Brand = B;

    fn near(self, _: usize) -> Self {
        self
    }

    fn space(self) -> Self {
        self
    }
}

impl<'r, B> io::Room<'r> for &'r mut Space<'_, B> {
    type Brand = B;

    fn near(self, _: usize) -> Space<'r, B> {
        self.lend()
    }

    fn space(self) -> Space<'r, B> {
        self.lend()
    }
}
