pub(crate) mod cqe;
use cqe::Envelope;

use crate::driver::{life::native::resolver::Resolver, result::poll::fault};

pub(crate) fn reclaim<'d, S, Report: crate::io::Report>(
    root: &mut Resolver<'_, 'd, Report, S>,
    packet: &mut Envelope<'d>,
) -> Result<(), fault::Fault> {
    let result = match packet.admit(&root.lifecycle.local) {
        Ok(()) => packet.reclaim(root.lifecycle),
        Err(cause) => Err(cause),
    };
    match result {
        Ok(()) => Ok(()),
        Err(cause) => {
            if let Some(buffer) = packet.buffer.take() {
                buffer.release(&mut root.lifecycle.local);
            }
            Err(cause)
        }
    }
}
