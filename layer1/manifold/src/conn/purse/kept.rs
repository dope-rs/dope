use crate::{
    conn::{
        self,
        purse::{debt, owner},
    },
    io,
};
use std::{fmt, ops};

/// so much of a message its place has paid for: an ordinary one asks nobody
const FREE: u32 = 1 << 10;

/// bytes that a stranger makes us keep, and the loan that covers them, counted by capacity
///
/// ```compile_fail,E0277
/// fn keep(came: &[u8]) -> dope_manifold::conn::Kept {
///     came.to_vec().into()
/// }
/// ```
///
/// only what came in this turn is owed without a question:
///
/// ```compile_fail,E0597
/// use dope_manifold::{conn, io};
///
/// fn keep<O>(kept: &mut conn::Kept, wire: &io::Io<'_, '_, O>) {
///     let made = vec![0; 1 << 20];
///     kept.push(&wire.seen, &wire.input, &made);
/// }
/// ```
pub struct Kept {
    text: Text,
    debt: debt::Debt,
}

struct Text {
    bytes: Vec<u8>,
    /// how long it will be at the most
    most: usize,
    /// how much of its front is gone
    from: u32,
    /// how much of it costs nothing
    free: u32,
}

impl Text {
    const NEW: Self = Self {
        bytes: Vec::new(),
        most: usize::MAX,
        from: 0,
        free: FREE,
    };

    /// what has to be owed for it
    const fn price(&self) -> u32 {
        (self.bytes.capacity() as u32).saturating_sub(self.free)
    }

    fn rest(&self) -> &[u8] {
        &self.bytes[self.from as usize..]
    }

    /// makes room behind it; what is gone in front of it goes once that is the larger part
    #[inline]
    fn pack(&mut self, more: usize) {
        if self.from != 0 && self.from as usize >= self.rest().len() {
            use std::mem::take;
            self.bytes.drain(..take(&mut self.from) as usize);
        }
        if self.bytes.capacity() - self.bytes.len() < more {
            self.grow(more);
        }
    }

    /// all that costs nothing at once, and then twice as much
    #[inline(never)]
    fn grow(&mut self, more: usize) {
        let (len, had) = (self.bytes.len(), self.bytes.capacity());
        let size = had.saturating_mul(2).max(self.free as usize).min(self.most);
        self.bytes.reserve_exact(more.max(size.saturating_sub(len)));
    }
}

impl Kept {
    /// the one message of a place, which has paid for a small one
    pub const fn new() -> Self {
        Self {
            text: Text::NEW,
            debt: debt::Debt::NONE,
        }
    }

    /// never grows beyond `most` while it is no longer than that
    #[must_use]
    pub fn until(self, most: usize) -> Self {
        let Self { text, debt } = self;
        Self {
            text: Text { most, ..text },
            debt,
        }
    }

    /// appends what `Input::take` gave of this turn's input; it is never refused, for the peer has just sent it
    pub fn push<'w>(&mut self, seen: &io::Seen<'_, '_>, _: &io::Input<'w>, part: &'w [u8]) {
        self.put(seen.owner(), part);
    }

    /// the same for a landing
    pub(crate) fn put(&mut self, owner: owner::Owner<'_>, part: &[u8]) {
        self.text.pack(part.len());
        self.debt.owe(self.text.price(), owner);
        self.text.bytes.extend_from_slice(part);
    }

    /// a piece that lies apart from the message of its place: it owes its first byte, and has no room behind it
    pub fn apart<'w>(seen: &io::Seen<'_, '_>, came: &io::Input<'w>, part: &'w [u8]) -> Self {
        let mut own = Self::new();
        own.text.free = 0;
        own.push(seen, came, part);
        own
    }

    /// the message of a place, begun with a copy of what lies in the window as its peer has sent it
    pub fn came(seen: &io::Seen<'_, '_>, text: Vec<u8>) -> Self {
        let mut own = Self::new();
        own.text.bytes = text;
        own.debt.owe(own.text.price(), seen.owner());
        own
    }

    /// nothing is kept any more and nothing owed; its memory, so much of it, stays for a next one of at most `most`
    pub fn rest(&mut self, most: usize) -> usize {
        self.text.bytes.clear();
        (self.text.most, self.text.from, self.text.free) = (most, 0, FREE);
        self.debt = debt::Debt::NONE;
        self.text.bytes.capacity()
    }

    /// appends what is kept already, with its loan
    pub fn join(&mut self, seen: &io::Seen<'_, '_>, mut other: Self) {
        if self.is_empty() {
            // its place has paid for so much of it
            (other.text.most, other.text.free) = (self.text.most, self.text.free);
            other.debt.cut(other.text.price());
            *self = other;
            return;
        }
        let (text, loan) = other.into();
        self.text.pack(text.len());
        if let Some(loan) = loan {
            self.debt.add(loan);
        }
        self.debt.owe(self.text.price(), seen.owner());
        self.text.bytes.extend_from_slice(&text);
    }

    /// appends what we have made, within a `loan` taken for it before
    pub fn add(&mut self, loan: conn::Loan, part: &[u8]) {
        self.text.bytes.reserve_exact(part.len());
        self.text.bytes.extend_from_slice(part);
        self.debt.add(loan);
        self.debt.cut(self.text.price());
    }

    /// a copy of `text` within a loan taken for it before; what that has too much goes back
    pub fn made(loan: conn::Loan, text: &[u8]) -> Self {
        let mut own = Self::new();
        own.text.free = 0;
        own.add(loan, text);
        own
    }

    /// the message of a place, begun with a text that we have made; `Err`: there is no room for a long one
    pub fn gift(seen: &io::Seen<'_, '_>, text: Vec<u8>) -> Result<Self, Vec<u8>> {
        let mut own = Self::new();
        own.text.bytes = text;
        let price = own.text.price();
        if price == 0 {
            return Ok(own);
        }
        let Some(loan) = seen.lend(price) else {
            return Err(own.text.bytes);
        };
        own.debt.add(loan);
        Ok(own)
    }

    /// drops the first `count` bytes; the memory stays for the next part, and so does its loan
    pub const fn skip(&mut self, count: usize) {
        self.text.from += count as u32;
    }

    /// drops what lies behind the first `len` bytes
    pub fn cut(&mut self, len: usize) {
        self.text.bytes.truncate(self.text.from as usize + len);
    }

    /// drops the first `count` bytes; an empty text gives its memory back
    pub fn leave(&mut self, count: usize) {
        self.skip(count);
        if self.is_empty() {
            *self = Self::new();
        }
    }

    /// the same for the text of a row, whose next one lies in the same small memory
    pub(crate) fn read(&mut self, count: usize) {
        self.skip(count);
        if self.is_empty() && self.debt.size() == 0 {
            self.text.bytes.clear();
            self.text.from = 0;
        } else if self.is_empty() {
            *self = Self::new();
        }
    }

    /// the text and its loan, for whoever keeps both
    pub fn into(mut self) -> (Vec<u8>, Option<conn::Loan>) {
        self.text.bytes.drain(..self.text.from as usize);
        (self.text.bytes, self.debt.into())
    }
}

impl Default for Kept {
    fn default() -> Self {
        Self::new()
    }
}

impl ops::Deref for Kept {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        self.text.rest()
    }
}

impl ops::DerefMut for Kept {
    fn deref_mut(&mut self) -> &mut [u8] {
        &mut self.text.bytes[self.text.from as usize..]
    }
}

impl AsRef<[u8]> for Kept {
    fn as_ref(&self) -> &[u8] {
        self
    }
}

impl AsMut<[u8]> for Kept {
    fn as_mut(&mut self) -> &mut [u8] {
        self
    }
}

impl fmt::Debug for Kept {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Kept({} bytes, {} owed)", self.len(), self.debt.size())
    }
}
