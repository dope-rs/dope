use std::{convert::Infallible, marker::PhantomData};

use dope_sys::io::reactor::event::kind::{
    Accept, Connect, Open, Read, Recv, Send, SendOwned, Socket, Sync, Tuning, Write,
};

use crate::driver::route::App;

pub trait Sealed {}

impl Sealed for Accept {}
impl Sealed for Recv {}
impl Sealed for Send {}
impl Sealed for SendOwned {}
impl Sealed for Socket {}
impl Sealed for Connect {}
impl Sealed for Open {}
impl Sealed for Tuning {}
impl Sealed for Write {}
impl Sealed for Sync {}
impl Sealed for Read {}
impl Sealed for Infallible {}
impl<R: App> Sealed for PhantomData<R> {}
