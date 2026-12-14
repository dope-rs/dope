use crate::{
    runtime::routing::{Count, Placement, Sealed, Shard},
    security::secrets,
};

pub struct Spread {
    pub(super) secret: secrets::Retry,
    pub(super) workers: Option<Count>,
}

impl Sealed for Spread {}

impl Spread {
    pub const fn new(secret: [u8; 32]) -> Self {
        Self {
            secret: secrets::Retry::new(secret),
            workers: None,
        }
    }
}

impl Placement for Spread {
    fn seed(&self, shard: Shard) -> Self {
        let workers = if shard == Shard::HOME {
            self.workers
        } else {
            None
        };
        Self {
            secret: self.secret.clone(),
            workers,
        }
    }

    fn steered(mut self, count: Option<Count>) -> Self {
        self.workers = count;
        self
    }
}
