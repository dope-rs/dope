use crate::keep;

/// a reserved place for a stream
#[must_use]
pub struct Seat(pub(super) u8);

impl Seat {
    /// the first free place, if the host allows one more stream
    pub(super) fn new<S>(open: u128, count: usize, host: &mut impl keep::Lent<S>) -> Option<Self> {
        let at = open.trailing_ones();
        if at as usize >= count {
            return None;
        }
        let stock = host.stock();
        stock.more = stock.more.checked_sub(u32::from(open != 0))?;
        Some(Self(at as u8))
    }

    /// the bell of the stream within its row
    pub(super) const fn part(&self, base: u32) -> u32 {
        1 + base + self.0 as u32
    }
}
