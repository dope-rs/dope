use dope_core::{
    dope_sys::io::reactor::event::kind,
    driver::retained::flight,
    io::{
        fd::handles,
        socket::{Prepared, option, pending},
        transfer,
    },
};
use o3::base::{cell::region, time::Positive};
use std::mem;

#[repr(C)]
pub(super) struct Config {
    pub(super) send_window: Positive,
    pub(super) options: option::Set,
}

#[derive(Default)]
#[repr(C, u8)]
pub(super) enum State<'d> {
    #[default]
    Released,
    Creating(handles::Creation<'d>, Config),
    ConnectRetry(handles::Descriptor<'d>, Config),
    Connecting(pending::Owner<'d, kind::Connect>, Positive),
    SendRetry(handles::Descriptor<'d>, usize),
    Sending(
        handles::Descriptor<'d>,
        flight::Flight<'d, kind::Send>,
        transfer::NonZero,
        usize,
    ),
}

pub(super) struct Control<'d, A> {
    pub(super) authority: Option<A>,
    pub(super) phase: State<'d>,
}

impl<A> Unpin for Control<'_, A> {}

pub(in crate::network::conn::oneshot) struct Cell<'d, A: 'd, P: Prepared, B: 'd> {
    pub(super) control: region::Value<region::Identity<'d>, Control<'d, A>>,
    pub(super) address: P,
    pub(super) payload: B,
}

const _: () = {
    assert!(
        mem::size_of::<handles::Creation<'_>>()
            == mem::size_of::<pending::Owner<'_, kind::Connect>>()
    );
    assert!(
        mem::align_of::<handles::Creation<'_>>()
            == mem::align_of::<pending::Owner<'_, kind::Connect>>()
    );
    assert!(
        mem::align_of::<pending::Owner<'_, kind::Connect>>()
            == mem::align_of::<handles::Descriptor<'_>>()
    );
    assert!(mem::align_of::<Config>() <= mem::align_of::<handles::Creation<'_>>());
    assert!(mem::size_of::<State<'_>>() <= 88);
};
