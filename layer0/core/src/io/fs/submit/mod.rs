pub(super) mod open;
pub(super) mod pending;
pub(super) mod request;

use std::os::fd::{AsFd as _, BorrowedFd};

use dope_sys::{
    engine::admit,
    io::{file, reactor::event::kind},
};
use o3::{
    buffer::{self, bytes::bounded::Value, write},
    depot::queue::indexed::fifo::resident::{self, Domain, Loan},
    mem::{Rejected, Return},
};

use crate::{
    Vacancy,
    driver::{
        self,
        life::native::Context,
        result::SubmitError,
        retained::flight::{self, Flight},
        route,
    },
    executor::session::Permit,
    io::fs::{
        Batch, File, Inspect, InspectError, Offset, OpenRequest, Pending, Read, Scratch, Watch,
    },
};

pub(crate) struct Grant<'a, A>(Vacancy<'a>, A);

impl<'a, A> Grant<'a, A> {
    pub(crate) fn into_parts(self) -> (Vacancy<'a>, A) {
        (self.0, self.1)
    }
}

type Attempt<'d, G, K> = Result<Pending<'d, G, K>, Rejected<G, SubmitError>>;
type Admission<'a, 'd, G, K> =
    Result<(G, Vacancy<'a>, flight::raw::Reserved<'a, 'd, K>), Rejected<G, SubmitError>>;
type Watching<'p, D, R, O> = Loan<'p, D, Read<R, Watch, ()>, O, resident::Return<Batch<R>>>;
type Stat<'d, G> = Result<Pending<'d, Inspect<G>, kind::Sync>, Rejected<G, InspectError>>;

#[repr(transparent)]
pub struct Submit<'s, 'i, 'd, Tag: route::Tag> {
    slots: &'s flight::raw::Slots<'d, Tag>,
    _permit: Permit<'i, 'd>,
}

impl<'s, 'i, 'd, Tag: route::Tag> Submit<'s, 'i, 'd, Tag> {
    pub const fn new(slots: &'s flight::raw::Slots<'d, Tag>, permit: Permit<'i, 'd>) -> Self {
        Self {
            slots,
            _permit: permit,
        }
    }

    fn admit<'a, G, K: kind::Flight>(
        &self,
        driver: &'a mut driver::Local<'d>,
        grant: G,
        target: route::Target<'d, Tag>,
    ) -> Admission<'a, 'd, G, K>
    where
        Tag: route::Select<K>,
    {
        match self.slots.admit(driver, target.operation::<K>()) {
            Ok((slot, reserved)) => Ok((grant, slot, reserved)),
            Err(error) => Err(Rejected::new(grant, error)),
        }
    }

    pub fn try_open<'p: 'i, D: Domain, T, O, N>(
        &self,
        driver: &mut driver::Local<'d>,
        grant: Loan<'p, D, OpenRequest<T>, O, N>,
        target: route::Target<'d, Tag>,
    ) -> Attempt<'d, Loan<'p, D, OpenRequest<T>, O, N>, kind::Open>
    where
        Tag: route::Select<kind::Open>,
    {
        let (grant, slot, reserved) = self.admit(driver, grant, target)?;
        let (entry, host) = reserved.retain(Grant(slot, grant.get().native()));
        admit::Retain::<Context>::open(entry);
        Ok(Pending::new(reserved, host, grant))
    }

    pub fn try_read_at<'p: 'i, D: Domain, R: Return<Item: buffer::raw::Target> + 'i, O>(
        &self,
        driver: &mut driver::Local<'d>,
        grant: Loan<'p, D, Read<R>, O>,
        target: route::Target<'d, Tag>,
    ) -> Attempt<'d, Loan<'p, D, Read<R>, O>, kind::Read>
    where
        Tag: route::Select<kind::Read>,
    {
        let (mut grant, slot, reserved) = self.admit(driver, grant, target)?;
        let Read(file, output, offset) = grant.get_mut();
        let (entry, host) = reserved.retain(Grant(slot, (file.as_fd(), output.suffix(), offset.0)));
        admit::Retain::<Context>::read_at(entry);
        Ok(Pending::new(reserved, host, grant))
    }

    pub fn try_watch<'p: 'i, D: Domain, R: Return<Item: buffer::raw::Target> + 'i, O>(
        &self,
        driver: &mut driver::Local<'d>,
        grant: Watching<'p, D, R, O>,
        target: route::Target<'d, Tag>,
    ) -> Attempt<'d, Watching<'p, D, R, O>, kind::Read>
    where
        Tag: route::Select<kind::Read>,
    {
        let (mut grant, slot, reserved) = self.admit(driver, grant, target)?;
        let Read(watch, output, ()) = grant.get_mut();
        let (entry, host) = reserved.retain(Grant(slot, (&*watch, output.suffix())));
        admit::Retain::<Context>::watch(entry);
        Ok(Pending::new(reserved, host, grant))
    }

    pub fn try_metadata<'p: 'i, D: Domain, O, N>(
        &self,
        driver: &mut driver::Local<'d>,
        grant: Loan<'p, D, File, O, N>,
        target: route::Target<'d, Tag>,
        pool: &Scratch,
    ) -> Stat<'d, Loan<'p, D, File, O, N>>
    where
        Tag: route::Select<kind::Sync>,
    {
        let mut inspect = pool.try_take(grant)?;
        let (slot, reserved) = match self.slots.admit(driver, target.operation::<kind::Sync>()) {
            Ok(pair) => pair,
            Err(error) => {
                return Err(Rejected::new(
                    inspect.release(pool),
                    InspectError::Submit(error),
                ));
            }
        };
        let (grant, output) = inspect.parts();
        let (entry, host) = reserved.retain(Grant(slot, (grant.get().as_fd(), output)));
        admit::Retain::<Context>::metadata(entry);
        Ok(Pending::new(reserved, host, inspect))
    }
}

impl<'d, Tag: route::Tag> Submit<'_, 'd, 'd, Tag> {
    pub fn try_open_ref(
        &self,
        driver: &mut driver::Local<'d>,
        request: &'d OpenRequest,
        target: route::Target<'d, Tag>,
    ) -> Result<Flight<'d, kind::Open>, SubmitError>
    where
        Tag: route::Select<kind::Open>,
    {
        let (slot, reserved) = self.slots.admit(driver, target.operation::<kind::Open>())?;
        let (entry, _) = reserved.retain(Grant(slot, request.native()));
        admit::Retain::<Context>::open(entry);
        Ok(reserved.into())
    }

    pub fn try_read_ref(
        &self,
        driver: &mut driver::Local<'d>,
        file: BorrowedFd<'d>,
        output: Value<&'d mut write::Output>,
        offset: Offset,
        target: route::Target<'d, Tag>,
    ) -> Result<Flight<'d, kind::Read>, SubmitError>
    where
        Tag: route::Select<kind::Read>,
    {
        let (slot, reserved) = self.slots.admit(driver, target.operation::<kind::Read>())?;
        let (entry, _) = reserved.retain(Grant(slot, (file, output, offset.0)));
        admit::Retain::<Context>::read_at(entry);
        Ok(reserved.into())
    }

    pub fn try_sync_ref(
        &self,
        driver: &mut driver::Local<'d>,
        file: BorrowedFd<'d>,
        mode: file::Sync,
        target: route::Target<'d, Tag>,
    ) -> Result<Flight<'d, kind::Sync>, SubmitError>
    where
        Tag: route::Select<kind::Sync>,
    {
        let (slot, reserved) = self.slots.admit(driver, target.operation::<kind::Sync>())?;
        let (entry, _) = reserved.retain(Grant(slot, (file, mode)));
        admit::Retain::<Context>::sync(entry);
        Ok(reserved.into())
    }
}
