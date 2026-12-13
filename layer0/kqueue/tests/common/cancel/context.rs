use std::{num::NonZeroUsize, ptr::NonNull};

use dope_kqueue::reactor::{read, retry};
use dope_sys::{Errno, io::socket::addr::Storage, memory::buffer::Extent};

use crate::common::{cancel::write::Key, slots::Slots};

#[derive(Clone, Copy)]
pub enum Context {}

impl read::Context for Context {
    type Slots = Slots;
    type Key = NonZeroUsize;
    type Flow = bool;
    type Datagram = ();
    type Peer = NonNull<Storage>;
    type Operation = ();

    const ACCEPT: () = ();
    const RECV: () = ();
    const MESSAGE: () = ();
}

impl<'a> retry::Context for &'a Context {
    type Slots = Slots;
    type Key = Key;
    type Operation = ();
    type Extent = ();
    type Hold = &'a ();
    type Outcome = Result<Length, Errno>;
    type Unit = Result<(), Errno>;

    const SEND: () = ();
    const CONNECT: () = ();

    fn sent(result: Result<Length, Errno>) -> Self::Outcome {
        result
    }
    fn connected(result: Result<(), Errno>) -> Self::Unit {
        result
    }
}

type Length = <() as Extent>::Length;
