use crate::conn::output::{control, delivery, transmit};
use crate::conn::stream::state::transmit::queue;
use crate::conn::wire::path;
use control::{
    encode,
    journal::{self, storage},
    kind, revision,
};
use o3::depot::array;

impl control::Pending {
    pub(in crate::conn) fn try_blocked_data<W: encode::Transaction, const N: usize>(
        &mut self,
        credit: &mut queue::Credit<kind::DataBlocked>,
        path: &path::State,
        frames: &mut W,
        limit: usize,
        slot: array::Vacant<'_, encode::Written, N>,
    ) -> Result<bool, transmit::Admission> {
        let record = delivery::Control::DataBlocked(credit.limit());
        self.write_blocked(credit, record, path, frames, limit, slot)
    }

    pub(in crate::conn) fn try_blocked_stream<W: encode::Transaction, const N: usize>(
        &mut self,
        stream: &mut queue::Occupied<'_, '_>,
        path: &path::State,
        frames: &mut W,
        limit: usize,
        slot: array::Vacant<'_, encode::Written, N>,
    ) -> Result<bool, transmit::Admission> {
        let id = stream.id();
        let credit = stream.credit_mut();
        let record = delivery::Control::StreamDataBlocked(id, credit.limit());
        self.write_blocked(credit, record, path, frames, limit, slot)
    }

    fn write_blocked<K, W: encode::Transaction, const N: usize>(
        &mut self,
        credit: &mut queue::Credit<K>,
        record: delivery::Control,
        path: &path::State,
        frames: &mut W,
        limit: usize,
        vacancy: array::Vacant<'_, encode::Written, N>,
    ) -> Result<bool, transmit::Admission> {
        let handle = if let Some(key) = credit.blocked {
            let Some(slot) = self.storage.entry(Some(key)) else {
                return Ok(false);
            };
            match slot.status {
                storage::Status::Queued => revision::Key::new(key.inner(), slot.revision),
                storage::Status::InFlight { .. } => return Ok(false),
            }
        } else {
            let owner = self.storage.try_insert(record)?;
            credit.blocked = Some(owner);
            revision::Key::new(owner.inner(), o3::depot::arena::slab::key::Generation::MIN)
        };
        self.write_control(
            handle,
            &record,
            journal::State::Ready,
            path,
            frames,
            limit,
            vacancy,
        )
        .map_err(|error| transmit::Admission::Payload {
            error,
            requested: limit,
        })
    }
}
