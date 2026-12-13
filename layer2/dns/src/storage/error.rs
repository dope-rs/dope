use dope::runtime::civil;
use o3::{
    alloc,
    depot::{Bounds, capacity},
};

use crate::config;

#[derive(Debug)]
pub enum Error {
    Config(config::Error),
    Lanes(capacity::Error),
    Branches(capacity::Error),
    Transactions(capacity::Error),
    Allocation(alloc::Error),
    Entries(Bounds),
    Clock(civil::Error),
}
