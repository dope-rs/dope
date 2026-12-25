use crate::{ask, file};

/// what has come, as it lies there: our own, or a page of the disk; at the end nothing
pub enum Piece {
    Own(Option<Vec<u8>>),
    Page(ask::Seat<file::Pool>),
}
