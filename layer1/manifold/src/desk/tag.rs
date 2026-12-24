use crate::desk::{self, asks};
use o3::data::line;

/// the right to end one order, once
///
/// ```compile_fail,E0382
/// use dope_manifold::desk::{Desk, Pool, Tag};
///
/// fn done<'d, U: Pool<Reply = u8>>(desk: &mut Desk<'d, U>, tag: Tag<'d, U>) {
///     tag.done(desk, 1);
///     tag.done(desk, 2);
/// }
/// ```
#[must_use]
pub struct Tag<'d, U: desk::Pool> {
    at: line::Key<asks::Place<'d, U>>,
    number: u8,
}

impl<'d, U: desk::Pool> Tag<'d, U> {
    pub(super) const fn new(at: line::Key<asks::Place<'d, U>>, number: u8) -> Self {
        const { assert!(size_of::<Option<Self>>() == 8) }
        Self { at, number }
    }

    pub const fn number(&self) -> u8 {
        self.number
    }

    /// the order while it runs
    pub fn open<'a>(&self, desk: &'a mut desk::Desk<'d, U>) -> crate::desk::Order<'a, 'd, U> {
        crate::desk::Order { desk, at: self.at }
    }

    pub fn done(self, desk: &mut desk::Desk<'d, U>, reply: U::Reply) {
        desk.end(self.at, Ok(reply), true);
    }

    /// ends with an answer in a buffer of its own
    pub fn whole(self, desk: &mut desk::Desk<'d, U>, bytes: Vec<u8>, reply: U::Reply) {
        const { assert!(!U::ENDLESS) }
        let crate::desk::Desk { asks, .. } = &mut *desk;
        let place = &mut asks.places[self.at];
        if place.is_asked() {
            if bytes.len() > place.credit.get() as usize {
                use crate::desk::Miss;
                return self.lose(desk, Miss::Long.into());
            }
            asks.spares.lend(&mut place.rare).heap.whole(bytes);
        }
        self.done(desk, reply);
    }

    pub fn fail(self, desk: &mut desk::Desk<'d, U>, fault: U::Fault) {
        desk.end(self.at, Err(fault), true);
    }

    /// fails; the asker may retry if it has seen no byte
    pub fn again(self, desk: &mut desk::Desk<'d, U>, fault: U::Fault) {
        let crate::desk::Desk { asks, .. } = &mut *desk;
        let place = &mut asks.places[self.at];
        if place.is_asked() && !place.seen.get() {
            asks.spares.lend(&mut place.rare).again = true;
        }
        self.fail(desk, fault);
    }

    /// fails with an unknown outcome: the asker learns whether all of it was sent
    pub fn lose(self, desk: &mut desk::Desk<'d, U>, fault: U::Fault) {
        desk.asks.told(self.at);
        self.fail(desk, fault);
    }
}
