use crate::suite::{device, stream};
use dope_sys::ring;

pub mod common;
pub mod sealed;
pub mod suite;

#[test]
fn talk() {
    stream::talk::<sealed::Engine>();
}

#[test]
fn ends() {
    stream::ends::<sealed::Engine>();
}

#[test]
fn doors() {
    stream::doors::<sealed::Engine>();
}

#[test]
fn order() {
    stream::order::<sealed::Engine>();
}

#[test]
fn accept() {
    suite::accept::check::<sealed::Engine>();
}

#[test]
fn buffers() {
    suite::buffers::check::<sealed::Engine>();
}

#[test]
fn devices() {
    device::check::<sealed::Engine>();
}

#[test]
fn files() {
    suite::files::check::<sealed::Engine>();
}

#[test]
fn full() {
    stream::full::<sealed::Engine>();
}

#[test]
fn native() {
    stream::full::<native::Engine>();
}

#[test]
fn look() {
    all::<native::Polled<native::Look>>();
}

#[test]
fn sleep() {
    all::<native::Polled<native::Sleep>>();
}

fn all<K: ring::raw::Kernel>() {
    stream::talk::<K>();
    stream::ends::<K>();
    stream::doors::<K>();
    stream::order::<K>();
    stream::full::<K>();
    suite::accept::check::<K>();
    suite::buffers::check::<K>();
    device::check::<K>();
    suite::files::check::<K>();
}
