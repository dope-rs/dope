use std::time;

use crate::conn::output::{self, recovery::delivery};
use crate::{conn, stream};

pub(in crate::conn) fn try_reject<'a, 'd, const DOMAIN: u8, B>(
    egress: &'a mut output::Egress,
    mut delivery: delivery::Delivery<'a, 'd, DOMAIN, B>,
    now: time::Instant,
) -> Result<(), conn::Error>
where
    B: stream::Recv,
{
    if conn::Epoch::Application
        .bind(&egress.recovery.spaces)
        .largest_acked
        .is_some()
    {
        return Err(conn::Error::ProtocolViolation);
    }
    egress
        .recovery
        .packet_journals
        .space_mut(conn::Epoch::Application)
        .drain_where(
            |journal| journal.transmission.is_early(),
            |journal, controls, streams| {
                delivery.lose(journal, controls, streams);
            },
        );
    delivery.streams.transmit.reject_early(delivery.control)?;
    delivery.try_update(egress, now).map_err(conn::Error::from)
}
