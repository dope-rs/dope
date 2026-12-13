pub mod seccomp;

use std::time::Duration;

pub const WAIT: Duration = Duration::from_secs(1);
pub const CAPACITY: u32 = 8;
pub const BATCH_WIDTH: u32 = 5;
pub const BATCHES: u64 = 3;
