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
    driver::route::KeyTag,
    executor,
    io::{event::Selected, fd::handles::Descriptor},
    ring::{Engine, Spec},
};
use dope_sys::io::reactor::event::{Reclaimed, Report};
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

pub struct Shutdown(pub bool);

impl Report for Shutdown {
    type Event = <Engine as Spec>::Reported;

    fn report(&mut self, event: Self::Event) {
        assert!(
            !self.0 && matches!(event, Reclaimed::Shutdown),
            "unexpected report {event:?}"
        );
        self.0 = true;
    }
}

type Delivery = (usize, Option<u8>, *const u8);

pub struct Receiving<'a, 'd> {
    pub sockets: [Descriptor<'d>; 2],
    pub held: &'a [Cell<Option<Received<'d>>>; 2],
    pub received: &'a Cell<usize>,
    pub tail: &'a [Cell<Option<Delivery>>; 2],
}

impl<'d> executor::Observer<'d> for Receiving<'_, 'd> {
    type Scope = PhantomData<KeyTag<1>>;

    fn receive<'event>(
        this: Pin<&Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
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
