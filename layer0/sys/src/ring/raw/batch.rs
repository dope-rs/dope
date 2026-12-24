use crate::ring;
use o3::proof::outcome;

/// returns to read, each with room for `need` entries
pub struct Batch<'q, K: ring::raw::Kernel> {
    port: &'q mut ring::raw::Port<K>,
    need: u32,
    most: u32,
    /// where the counted rows end
    last: u32,
}

impl<'q, K: ring::raw::Kernel> Batch<'q, K> {
    pub(super) const fn new(port: &'q mut ring::raw::Port<K>, need: u32) -> Self {
        let last = port.queues.returns.count().read;
        Self {
            port,
            need,
            most: u32::MAX,
            last,
        }
    }

    pub const fn most(self, most: u32) -> Self {
        Self { most, ..self }
    }

    /// stays the front until it is taken
    #[inline(always)]
    pub fn front(&mut self) -> Option<ring::raw::Head<'_>> {
        if self.port.queues.returns.count().read == self.last {
            self.next().ok()?;
        }
        let queues = &mut self.port.queues;
        let row = queues.returns.front();
        Some(ring::raw::Head { row, queues })
    }

    #[inline(always)]
    fn next(&mut self) -> Result<(), outcome::Dry> {
        if self.is_over() || self.port.queues.returns.room() == 0 {
            return Err(outcome::Dry);
        }
        let mut places = self.places();
        if places == 0 {
            places = self.make();
        }
        let rows = self.port.queues.returns.room().min(self.most).min(places);
        self.most -= rows;
        self.last = self.last.wrapping_add(rows);
        if rows == 0 { Err(outcome::Dry) } else { Ok(()) }
    }

    /// how many rows can each submit `need` entries
    const fn places(&self) -> u32 {
        match self.port.room().checked_div(self.need) {
            Some(places) => places,
            None => u32::MAX,
        }
    }

    /// submits the queue to make room, if known returns are still unread
    #[cold]
    fn make(&mut self) -> u32 {
        if !self.is_over() && self.port.behind() != 0 {
            self.port.commit(ring::raw::Until::Taken);
        }
        let places = self.places();
        if places == 0 && self.port.queues.entries.held() == 0 {
            use crate::kernel::raw::Native;
            let (room, need) = (self.port.room(), self.need);
            Native::invalid(format_args!("a ring of {room} entries, and {need} at once"))
        }
        places
    }

    pub const fn is_over(&self) -> bool {
        self.most == 0
    }

    pub const fn count(&self) -> Option<ring::raw::Count> {
        self.port.count()
    }

    pub fn hand(&mut self) {
        if self.port.whole {
            self.port.commit(ring::raw::Until::Taken);
        }
    }
}
