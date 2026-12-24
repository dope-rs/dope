use crate::io;
use dope::queue;
use o3::data::bytes;

pub(super) mod lent;

/// what goes out, and whose memory it lies in
pub enum Text<'a, 'w, L> {
    /// its own, which a wire may keep
    Load(&'a mut bytes::Rest<L>),
    /// the input of the turn, so many bytes of it
    Came(&'a mut io::Input<'w>, &'a mut usize),
    /// for this call only, from there on
    Bytes(&'a [u8], &'a mut usize),
}

impl<'w, L: AsRef<[u8]> + Clone> Text<'_, 'w, L> {
    #[inline(always)]
    pub fn bytes(&self) -> &[u8] {
        match self {
            Self::Load(rest) => rest.as_ref(),
            Self::Came(input, left) => {
                let bytes = input.bytes();
                &bytes[..bytes.len().min(**left)]
            }
            Self::Bytes(bytes, from) => &bytes[**from..],
        }
    }

    /// the next `count` bytes are out
    #[inline(always)]
    pub fn skip(&mut self, count: usize) {
        match self {
            Self::Load(rest) => rest.take(count),
            Self::Came(input, left) => {
                input.take(count);
                **left -= count;
            }
            Self::Bytes(_, from) => **from += count,
        }
    }

    /// the next `count` bytes as a loan; `None`: they have to be copied
    #[inline(always)]
    pub fn lend(&mut self, count: usize) -> Option<io::Lent<'w, L>> {
        match self {
            Self::Load(rest) => {
                let lent = rest.clone();
                rest.take(count);
                Some(io::Lent::Load(lent))
            }
            Self::Came(input, left) => {
                let bytes = input.take(count)?;
                **left -= count;
                Some(io::Lent::Came(bytes))
            }
            Self::Bytes(..) => None,
        }
    }
    /// copies as much as fits; `Full` if something is left
    pub fn copy(&mut self, mut space: queue::Space<'_>) -> Result<(), queue::Full> {
        let count = space.pour(self.bytes());
        self.skip(count);
        if self.bytes().is_empty() {
            Ok(())
        } else {
            Err(queue::Full)
        }
    }

    /// copies as much as fits, at most `most`, behind `HEAD` bytes
    pub fn frame<'s, const HEAD: usize>(
        &mut self,
        space: queue::Space<'s>,
        most: usize,
    ) -> Result<(&'s mut [u8; HEAD], usize), queue::Full> {
        let left = self.bytes();
        let (head, place) = space.frame(left.len().min(most))?;
        let count = place.len();
        place.copy_from_slice(&left[..count]);
        self.skip(count);
        Ok((head, count))
    }
}
