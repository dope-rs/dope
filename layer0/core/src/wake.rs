use o3::{
    data::set,
    proof::{outcome, range},
    store::layout,
};
use std::{num, ops};

const WORDS: u32 = 1 << 20;
const WORD: u32 = u64::BITS;

type Key = range::Fitted<num::NonZeroU32, range::Degree<{ WORDS as usize }>>;

/// which bells have rung: a bit for each, and an index of the words that hold one
pub struct Bell {
    words: set::Marks<{ WORDS as usize }>,
    rung: set::Grove<{ WORDS as usize }, { set::Grove::<{ WORDS as usize }, 0>::WORDS }>,
}

/// one bell; the first word is reserved
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct At(num::NonZeroU32);

/// how many words a set of rows takes
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Size(u32);

/// rows laid out side by side, each in its own words: its own bell, then its parts
#[derive(Clone, Copy)]
pub struct Rows {
    first: At,
    wide: u32,
}

/// a handle that rings one bell
#[derive(Clone, Copy)]
pub struct Wake<'d> {
    pub bell: &'d Bell,
    pub at: At,
}

/// drains what has rung in a row
pub struct Heard<'a> {
    bell: &'a Bell,
    first: u32,
    wide: u32,
    word: u32,
    bits: u64,
}

impl Size {
    pub const NONE: Self = Self(0);

    /// `rows` rows with `parts` parts each
    pub const fn of(rows: u32, parts: u32) -> Self {
        Self(rows * (1 + parts).div_ceil(WORD))
    }

    pub const fn and(self, other: Self) -> Self {
        Self(self.0 + other.0)
    }
}

impl At {
    pub const FIRST: Self = Self(num::NonZeroU32::MIN.saturating_add(WORD - 1));

    /// the first bell after these
    pub const fn after(self, before: Size) -> Self {
        Self(self.0.saturating_add(before.0 * WORD))
    }

    /// rows that start here, with `parts` parts each
    pub const fn rows(self, parts: u32) -> Rows {
        Rows {
            first: self,
            wide: Size::of(1, parts).0,
        }
    }

    pub const fn fits(self) -> bool {
        self.0.get() <= WORDS * WORD
    }
}

/// a row without parts
impl From<u32> for At {
    fn from(row: u32) -> Self {
        Self::FIRST.after(Size(row))
    }
}

impl Rows {
    /// the row's own bell
    pub const fn at(self, row: u32) -> At {
        self.first.after(Size(row * self.wide))
    }

    const fn word(self, row: u32) -> u32 {
        self.first.0.get() / WORD + row * self.wide
    }
}

impl Bell {
    pub fn new() -> Result<Self, layout::Starved> {
        Ok(Self {
            words: set::Marks::new()?,
            rung: set::Grove::new()?,
        })
    }

    fn key(word: u32) -> Key {
        match Key::try_new(u64::from(word)) {
            Ok(key) => key,
            Err(cause) => {
                use dope_sys::kernel::raw::Native;
                Native::invalid(format_args!("bell {cause:?}"))
            }
        }
    }

    pub fn wake(&self, at: impl Into<At>) -> Wake<'_> {
        Wake {
            bell: self,
            at: at.into(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.rung.is_empty()
    }

    /// takes the next rung row without parts, round-robin
    pub fn next(&self) -> Result<u32, outcome::Dry> {
        let word = self.rung.take()?.get().get();
        self.words.take(word);
        Ok(word - 1)
    }

    /// the first rung row in the range; hear it, or put it back with `again`
    #[inline(always)]
    pub fn within(&self, rows: Rows, some: ops::Range<u32>) -> Result<u32, outcome::Dry> {
        let (first, last) = (rows.word(some.start), rows.word(some.end) - 1);
        let (first, last) = (Self::key(first), Self::key(last));
        // a row of several words stays in: its hearer drains it word by word
        let found = if rows.wide == 1 {
            self.rung.within(first, last)
        } else {
            self.rung.first(first, last)
        }?;
        Ok((found.get().get() - rows.word(0)) / rows.wide)
    }

    /// puts back a row that `within` took and nobody heard
    #[inline(always)]
    pub fn again(&self, rows: Rows, row: u32) {
        if rows.wide == 1 {
            self.rung.insert(Self::key(rows.word(row)));
        }
    }

    #[inline(always)]
    pub fn heard(&self, rows: Rows, row: u32) -> Heard<'_> {
        let (first, wide) = (rows.word(row), rows.wide);
        let bits = if wide == 1 { self.words.take(first) } else { 0 };
        Heard {
            bell: self,
            first,
            wide,
            word: first,
            bits,
        }
    }

    /// takes a row that `within` leaves in, for nobody can hear it now; its bells stay rung until `loud`
    pub fn hush(&self, rows: Rows, row: u32) {
        if rows.wide != 1 {
            let [first, last] = [0, rows.wide - 1].map(|at| Self::key(rows.word(row) + at));
            while self.rung.within(first, last).is_ok() {}
        }
    }

    /// puts back what `hush` took
    pub fn loud(&self, rows: Rows, row: u32) {
        for word in rows.word(row)..rows.word(row + 1) {
            let mut bits = self.words.take(word);
            if bits != 0 {
                self.rung.insert(Self::key(word));
            }
            while bits != 0 {
                self.words.put(word * WORD + bits.trailing_zeros());
                bits &= bits - 1;
            }
        }
    }

    /// silences the whole row
    pub fn clear(&self, rows: Rows, row: u32) {
        let _ = self.within(rows, row..row + 1);
        for _ in self.heard(rows, row) {}
    }
}

impl Iterator for Heard<'_> {
    /// `None` is the row's own bell
    type Item = Option<u32>;

    #[inline(always)]
    fn next(&mut self) -> Option<Self::Item> {
        let Self {
            bell, first, wide, ..
        } = *self;
        if self.bits == 0 {
            if wide == 1 {
                return None;
            }
            let [from, to] = [first, first + wide - 1].map(Bell::key);
            self.word = bell.rung.within(from, to).ok()?.get().get();
            self.bits = bell.words.take(self.word);
        }
        let bit = self.bits.trailing_zeros();
        self.bits &= self.bits - 1;
        Some(((self.word - first) * WORD + bit).checked_sub(1))
    }
}

impl Wake<'_> {
    pub const fn part(self, at: u32) -> Self {
        let Self { bell, at: own } = self;
        let at = At(own.0.saturating_add(at));
        Self { bell, at }
    }

    pub fn wake(self) {
        let at = self.at.0.get();
        self.bell.words.put(at);
        self.bell.rung.insert(Bell::key(at / WORD));
    }
}

const _: () = assert!(size_of::<Option<Wake<'_>>>() == 16);
