pub(crate) mod cqe;
use cqe::Envelope;

use crate::driver::{life::Lifecycle, result::poll::fault};

pub(crate) fn reclaim<'d, Report: crate::io::Report>(
    root: &mut Lifecycle<'d, Report>,
    packet: &mut Envelope<'d>,
) -> Result<(), fault::Fault> {
    let result = match packet.admit(&root.local) {
        Ok(()) => packet.reclaim(root),
        Err(cause) => Err(cause),
    };
    match result {
        Ok(()) => Ok(()),
        Err(cause) => {
            if let Some(buffer) = packet.buffer.take() {
                buffer.release(&mut root.local);
            }
            Err(cause)
        }
    }
}
