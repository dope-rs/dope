use crate::network::conn::setup::Native;
use crate::network::{
    conn::{
        Source,
        egress::{self, reserve::error},
        slot::transmit,
    },
    wire::{self, send},
};
use dope_core::driver::receive::Target as _;
use dope_core::driver::route::Identity;
use dope_core::io::transfer;
use dope_net::link::egress::data;
use o3::buffer;
use send::Store as _;
use std::marker::PhantomData;

#[must_use]
pub enum Rejected<B> {
    ConnectionUnavailable(egress::NonEmpty<B>),
    Egress(error::Capacity<B>),
}

pub struct Complete<'a, S>(&'a mut S);

impl<'a, S: send::Store> Complete<'a, S> {
    pub fn get_mut(&mut self) -> &mut S {
        self.0
    }

    pub fn output(self) -> Option<Output<'a, S>> {
        Some(Output {
            view: self.0.output()?,
            store: PhantomData,
        })
    }
}

#[repr(transparent)]
pub struct Output<'a, S> {
    view: transfer::View<'a, true>,
    store: PhantomData<&'a S>,
}

impl<'a, S> Output<'a, S> {
    fn into_view(self) -> transfer::View<'a, true> {
        self.view
    }
}

pub(crate) mod sealed;

pub(crate) trait Resume<'d, T> {
    fn resume<'a>(
        &'a self,
        item: &'a T,
        offset: data::Offset,
    ) -> Option<impl buffer::raw::Scatter<'a>>;
}

impl<'d, T: data::Payload<'d>> Resume<'d, T> for () {
    fn resume<'a>(
        &'a self,
        item: &'a T,
        offset: data::Offset,
    ) -> Option<impl buffer::raw::Scatter<'a>> {
        item.resume(offset)
    }
}

fn wake<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec>(
    conn: &mut crate::Control<'w, 'd, ID, W, impl Native<'d>>,
    origin: Option<Source>,
) {
    let (native, (send, fields)) = conn;
    if origin == Some(Source::Terminal) {
        if !send.view().len().is_zero() {
            native.receiver().activate();
        } else {
            transmit::finish_end(conn);
        }
    } else if fields.terminal.has_send() {
        native.receiver().activate();
    }
}
