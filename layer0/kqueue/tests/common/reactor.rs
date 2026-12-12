use dope_core::dope_sys::io::reactor::event::Report;
use dope_core::io::event::Dispatch;
use std::{
    cell::Cell,
    convert::Infallible,
    io::{self, Read as _},
    marker::PhantomData,
    ops::ControlFlow,
    os::{
        fd::{AsFd, BorrowedFd},
        unix::net::UnixStream,
    },
    pin::Pin,
};

use dope_core::{
    dope_sys::table::token::host,
    driver::{life::Lifecycle, retained::flight, route::KeyTag, schedule, settings},
    executor,
    io::{event::Selected, fd::handles::Descriptor},
};
use o3::buffer::{bytes::bounded::Value, storage::provided};

pub struct Source<'a> {
    pub reader: UnixStream,
    pub read: &'a Cell<Option<io::Result<u8>>>,
}

impl AsFd for Source<'_> {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.reader.as_fd()
    }
}

impl executor::Source for Source<'_> {}

impl executor::Startup for Source<'_> {
    type Error = Infallible;
    type Target = Infallible;

    fn failed(target: &Self::Target) {
        match *target {}
    }

    fn observed(&self, _: executor::Requested<Self>) -> ControlFlow<()> {
        let mut byte = [0];
        self.read
            .set(Some((&self.reader).read_exact(&mut byte).map(|()| byte[0])));
        ControlFlow::Continue(())
    }
}

type Delivery = (usize, Option<u8>, *const u8);

pub struct Receiving<'a, 'd> {
    pub sockets: [Descriptor<'d>; 2],
    pub held: &'a [Cell<Option<Received<'d>>>; 2],
    pub received: &'a Cell<usize>,
    pub tail: &'a [Cell<Option<Delivery>>; 2],
}

impl<'d> executor::raw::Layout<'d> for Receiving<'_, 'd> {
    type Scope = PhantomData<KeyTag<1>>;
    type ParkPlan = ();
}

// SAFETY: both descriptors and their route remain with this installed owner.
// The first two deliveries retain the exact pool leases; subsequent ones drop them.
unsafe impl<'d> executor::raw::App<'d> for Receiving<'_, 'd> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<KeyTag<1>>();

    fn dispatch<'event>(
        this: Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        _: &mut Lifecycle<'d, impl Report<Event = Reported<'d>>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        let member = match event.select() {
            Selected::RecvData(member) => member,
            other => return ControlFlow::Break(other.dispatch()),
        };
        let index = this.received.get();
        let (done, _) = member.take();
        let (_, _, data) = done.into_batch();
        if index < 2 {
            this.held[index].set(Some(data));
        } else if let Some(tail) = this.tail.get(index - 2) {
            let bytes = data.as_ref();
            tail.set(Some((bytes.len(), bytes.first().copied(), bytes.as_ptr())));
        }
        this.received.set(index + 1);
        ControlFlow::Continue(())
    }
}

type Received<'d> =
    Value<provided::raw::Slice<&'d mut [u8], provided::raw::Owner<'d, provided::raw::Open, ()>>>;
type Reported<'d> = <flight::Complete<'d> as host::Flight>::Reported;
