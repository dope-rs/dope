mod bodies;
pub mod events;
pub(in crate::conn) mod frames;
mod receiver;
mod retry;

pub(crate) use bodies::Policy;

use crate::conn;
use crate::conn::wire::path;

pub(crate) type Received = (Result<(), conn::Error>, Option<path::reset::Token>);
