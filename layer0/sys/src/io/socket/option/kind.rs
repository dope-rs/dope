use o3::depot::array::Index;

/// One validated scalar stream option in its fixed application order.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(transparent)]
pub struct Kind(Index<{ Kind::COUNT }>);

impl Kind {
    pub const COUNT: usize = 7;
    pub const NO_DELAY: Self = Self(Index::at::<0>());
    pub const KEEP_ALIVE: Self = Self(Index::at::<1>());
    pub const RECV_BUFFER: Self = Self(Index::at::<2>());
    pub const SEND_BUFFER: Self = Self(Index::at::<3>());
    pub const KEEP_ALIVE_IDLE: Self = Self(Index::at::<4>());
    pub const KEEP_ALIVE_INTERVAL: Self = Self(Index::at::<5>());
    pub const KEEP_ALIVE_RETRIES: Self = Self(Index::at::<6>());

    pub const fn bit_index(self) -> Index<{ Self::COUNT }> {
        self.0
    }
}

impl From<Index<{ Kind::COUNT }>> for Kind {
    fn from(index: Index<{ Kind::COUNT }>) -> Self {
        Self(index)
    }
}
