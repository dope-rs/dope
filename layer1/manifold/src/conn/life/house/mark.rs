/// what a house with fewer seats than rows knows of one of them
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Mark(u16);

impl Mark {
    pub(crate) const NONE: Self = Self(0);
    /// it may have a turn, and an answer under way; every row does in a house with a seat for each
    pub(crate) const SITS: Self = Self(1);
    /// it is in one of the lists of those who sit
    pub(crate) const LISTED: Self = Self(1 << 1);
    /// the kernel was asked what it still holds of it
    pub(crate) const ASKED: Self = Self(1 << 2);
    /// that was about an earlier guest
    pub(crate) const OTHER: Self = Self(1 << 3);
    /// it is in the line for a seat
    pub(crate) const STANDS: Self = Self(1 << 4);
    /// it was the first in the line, and is read with the window that was laid for it
    pub(crate) const NEXT: Self = Self(1 << 5);
    /// one of the two
    pub(super) const WAITS: Self = Self(Self::STANDS.0 | Self::NEXT.0);
    /// its receive found no window
    pub(crate) const DRY: Self = Self(1 << 6);
    /// what it wants a turn for
    pub(crate) const OPENS: Self = Self(1 << 7);
    pub(crate) const LATE: Self = Self(1 << 8);
    pub(crate) const AFTER: Self = Self(1 << 9);
    pub(crate) const RUNG: Self = Self(1 << 10);
    pub(crate) const CAME: Self = Self(1 << 11);
    /// its peer has a wide window, and keeps it until he goes
    pub(crate) const WIDE: Self = Self(1 << 12);

    /// whether one of them is set
    pub(crate) const fn contains(self, some: Self) -> bool {
        self.0 & some.0 != 0
    }

    pub(crate) const fn add(&mut self, other: Self) {
        self.0 |= other.0;
    }

    pub(crate) const fn less(&mut self, other: Self) {
        self.0 &= !other.0;
    }

    /// the first of what it wants a turn for; one turn hears its bell and what has come
    pub(super) const fn turn(self) -> Option<Self> {
        let alone = self.0 & (Self::OPENS.0 | Self::LATE.0 | Self::AFTER.0);
        let other = self.0 & (Self::RUNG.0 | Self::CAME.0);
        if alone != 0 {
            Some(Self(alone.isolate_lowest_one()))
        } else if other != 0 {
            Some(Self(other))
        } else {
            None
        }
    }

    /// what stays when its guest has gone
    pub(super) const fn leave(&mut self) {
        let is_asked = self.contains(Self::ASKED);
        self.0 &= Self::LISTED.0 | Self::ASKED.0 | Self::OTHER.0;
        if is_asked {
            self.add(Self::OTHER);
        }
    }
}
