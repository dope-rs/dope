use std::{convert::Infallible, marker::PhantomData};

use dope_sys::io::reactor::event::kind::Flight;

use crate::driver::route::App;

pub trait Sealed<C = ()> {}
impl<F: Flight> Sealed<F> for F {}

impl Sealed for Infallible {}
impl<R: App> Sealed for PhantomData<R> {}
