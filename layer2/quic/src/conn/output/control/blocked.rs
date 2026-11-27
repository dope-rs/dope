use crate::conn::output::control;
use crate::conn::stream::state::transmit::queue;
use control::{encode, journal::storage, kind};

/// Holds the original credit owner and control storage for one advisory selection.
pub(in crate::conn) struct Blocked<'a, T> {
    pending: &'a mut control::Pending,
    credit: T,
}

impl<'a, T> Blocked<'a, T> {
    pub(in crate::conn) fn new(pending: &'a mut control::Pending, credit: T) -> Self {
        Self { pending, credit }
    }
}

impl<'a, K> Blocked<'a, &mut queue::Credit<K>> {
    fn select(
        self,
        record: encode::Blocked,
    ) -> Result<Option<encode::Selected<'a>>, control::Admission> {
        let probe = self.pending.probe.view();
        if let Some(key) = self.credit.blocked {
            let Some(slot) = self.pending.storage.owner(key) else {
                return Ok(None);
            };
            return match slot.entry().status {
                storage::Status::Queued => {
                    Ok(Some(encode::Selected::blocked(slot.revision(), record, probe)))
                }
                storage::Status::InFlight { .. } => Ok(None),
            };
        }
        let slot = self.pending.storage.try_insert(record.record())?;
        self.credit.blocked = Some(slot.owner());
        Ok(Some(encode::Selected::blocked(slot.revision(), record, probe)))
    }
}

impl<'a> Blocked<'a, &mut queue::Credit<kind::DataBlocked>> {
    pub(in crate::conn) fn try_data(
        self,
    ) -> Result<Option<encode::Selected<'a>>, control::Admission> {
        let record = encode::Blocked::Data(self.credit.limit());
        self.select(record)
    }
}

impl<'a, 'd> Blocked<'a, &mut queue::Occupied<'_, 'd>> {
    pub(in crate::conn) fn try_stream(
        self,
    ) -> Result<Option<encode::Selected<'a>>, control::Admission> {
        let id = self.credit.id();
        let credit = self.credit.credit_mut();
        let record = encode::Blocked::Stream(id, credit.limit());
        Blocked::new(self.pending, credit).select(record)
    }
}

const _: () = {
    assert!(
        std::mem::size_of::<Blocked<'static, &'static mut queue::Credit<kind::DataBlocked>>>()
            == 16
    );
    assert!(
        std::mem::size_of::<
            Blocked<'static, &'static mut queue::Occupied<'static, 'static>>,
        >() == 16
    );
};
