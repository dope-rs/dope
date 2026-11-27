use std::{cell::Cell, net, rc::Rc};

use dope_test::harness::signals::Gate;

use crate::common::Sequence;

pub const PENDING: u16 = 257;

#[derive(Clone, Copy)]
pub enum Mode {
    Queue,
    Flight,
}

pub struct State<'a> {
    pub addr: net::SocketAddr,
    pub(crate) payloads: Option<Vec<Vec<u8>>>,
    pub mode: Mode,
    pub queued: Gate,
    pub(crate) audit: Rc<Sequence>,
    pub(crate) owned: &'a Cell<bool>,
}

impl State<'_> {
    pub fn payloads() -> Vec<Vec<u8>> {
        (0..PENDING)
            .map(|index| index.to_ne_bytes().to_vec())
            .collect()
    }
}
