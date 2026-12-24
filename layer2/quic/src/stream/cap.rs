/// bytes sent against a limit set by the peer (RFC 9000, 4.1)
#[derive(Debug)]
pub(crate) struct Cap {
    limit: u64,
    pub(super) spent: u64,
    told: bool,
}

impl Cap {
    pub(super) const fn new(limit: u64) -> Self {
        Self {
            limit,
            spent: 0,
            told: false,
        }
    }

    pub(crate) fn raise(&mut self, limit: u64) {
        if limit > self.limit {
            self.limit = limit;
            self.told = false;
        }
    }

    pub(crate) const fn left(&self) -> u64 {
        self.limit - self.spent
    }

    pub(crate) const fn spend(&mut self, count: u64) {
        self.spent += count;
    }

    pub(crate) fn blocked(&mut self) -> Option<u64> {
        if self.spent == self.limit && !self.told {
            self.told = true;
            Some(self.limit)
        } else {
            None
        }
    }
}
