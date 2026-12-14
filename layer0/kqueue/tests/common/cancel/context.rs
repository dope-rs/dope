use std::{num::NonZeroUsize, ptr::NonNull};

use dope_kqueue::reactor::{read, retry};
use dope_sys::io::socket::addr::Storage;

use crate::common::{cancel::write::Key, slots::Slots};

#[derive(Clone, Copy)]
pub enum Context {}

impl read::Context for Context {
    type Slots = Slots;
    type Key = NonZeroUsize;
    type Flow = bool;
    type Datagram = ();
    type Peer = NonNull<Storage>;
}

impl<'a> retry::Context for &'a Context {
    type Slots = Slots;
    type Key = Key;
    type Hold = &'a ();
}
