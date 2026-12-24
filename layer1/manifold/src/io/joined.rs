use crate::io;
use std::{mem, ops};

/// joins the payloads of consecutive frames in place, at the front of the input
///
/// ```
/// use dope_manifold::io::{Input, Joined};
///
/// let mut bytes = *b"<one><two>..";
/// let mut text = Joined::default();
/// let mut input = Input::new(&mut bytes, 0);
/// text.join(&mut input, 1..4, 5);
/// text.join(&mut input, 1..4, 5);
/// assert_eq!(&input.bytes()[..text.len()], b"onetwo");
/// assert_eq!(&input.bytes()[text.end()..], b"..");
/// text.leave(&mut input, 6);
/// assert_eq!(input.bytes(), b"..");
/// ```
#[derive(Default)]
pub struct Joined {
    len: usize,
    gap: usize,
}

impl Joined {
    /// the gap that `leave` tolerates behind unread text
    pub const GAP: usize = 1024;

    pub const fn len(&self) -> usize {
        self.len
    }

    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// where the next frame begins
    pub const fn end(&self) -> usize {
        self.len + self.gap
    }

    /// skips a frame of `size` bytes without payload
    pub const fn pass(&mut self, size: usize) {
        self.gap += size;
    }

    /// appends the payload `text` of the next frame of `size` bytes; the shorter side is moved
    #[inline]
    pub fn join(&mut self, input: &mut io::Input<'_>, text: ops::Range<usize>, size: usize) {
        let (from, count) = (self.end() + text.start, text.len());
        if count < self.len {
            input.get_mut().copy_within(from..from + count, self.len);
            self.gap += size - count;
        } else {
            let start = from - self.len;
            if self.len != 0 {
                input.get_mut().copy_within(..self.len, start);
            }
            self.gap = size - text.end;
            input.take(start);
        }
        self.len += count;
    }

    /// appends `text`, copied out of the next frame of `size` bytes; it takes the place of that frame
    pub fn lay(&mut self, input: &mut io::Input<'_>, text: &[u8], size: usize) {
        input.get_mut()[self.len..][..text.len()].copy_from_slice(text);
        self.len += text.len();
        self.gap += size - text.len();
    }

    /// takes the first `count` bytes of the text
    #[inline]
    pub fn leave<'w>(&mut self, input: &mut io::Input<'w>, count: usize) -> &'w mut [u8] {
        self.len -= count;
        let over = if self.len == 0 {
            mem::take(&mut self.gap)
        } else {
            0
        };
        let part = input.take(count + over).unwrap_or_default();
        if self.gap > Self::GAP {
            self.close(input);
        }
        part.get_mut(..count).unwrap_or_default()
    }

    /// closes the gap between the text and the unread input
    pub fn close(&mut self, input: &mut io::Input<'_>) {
        if self.gap != 0 {
            let gap = mem::take(&mut self.gap);
            input.get_mut().copy_within(..self.len, gap);
            input.take(gap);
        }
    }
}
