mod bodies;
pub mod events;
pub(in crate::conn) mod frames;
mod receiver;
mod retry;

pub(crate) use bodies::Policy;

use crate::conn::wire::path;
use crate::{conn, stream};

pub(crate) type Received = (Result<(), conn::Error>, Option<path::reset::Token>);

impl<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>
    conn::Machine<'d, DOMAIN, B, TRACKED>
{
    fn reject_packet<T>(&mut self, error: conn::Error) -> Result<T, conn::Error> {
        if self.close(&error) {
            self.mark(conn::Effects::LIFECYCLE);
        }
        if matches!(error, conn::Error::Timing(_)) {
            self.mark(conn::Effects::LIFECYCLE);
        }
        Err(error)
    }
}
