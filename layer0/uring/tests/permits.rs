pub mod common;

use dope_sys::table::permit::{Create as _, Queue as _, Source, State};
use dope_uring::Backend;

use crate::common::ring::key::Generation;

#[test]
fn grants_in_order() {
    let permit = <<Backend as Source>::Queue<Generation, u32>>::try_acquire()
        .expect("native receive permits are available");
    let registry = <<Backend as Source>::Queue<Generation, u32>>::try_new(4)
        .expect("the four-entry permit registry must allocate");

    assert!(registry.try_arm(&permit, 2, Generation(12)).is_ok());
    assert!(registry.try_arm(&permit, 0, Generation(10)).is_ok());
    assert!(registry.try_arm(&permit, 3, Generation(13)).is_ok());
    assert!(registry.cancel(&permit, 0, Generation(10)) == State::Waiting);
    assert!(registry.grant_one(&permit) == Some((2, Generation(12))));
    assert!(registry.grant_one(&permit) == Some((3, Generation(13))));
    assert!(registry.grant_one(&permit).is_none());
    assert!(registry.cancel(&permit, 2, Generation(12)) == State::Granted(Generation(12)));
    assert!(registry.take(&permit, 3, Generation(13)) == State::Granted(Generation(13)));
}

#[test]
fn take_is_exact() {
    let permit = <<Backend as Source>::Queue<Generation, u32>>::try_acquire()
        .expect("native receive permits are available");
    let registry = <<Backend as Source>::Queue<Generation, u32>>::try_new(1)
        .expect("the one-entry permit registry must allocate");

    assert!(registry.try_arm(&permit, 0, Generation(1)).is_ok());
    assert!(registry.take(&permit, 0, Generation(1)) == State::Waiting);
    assert!(registry.try_arm(&permit, 0, Generation(2)) == Err(Generation(2)));
    assert!(registry.cancel(&permit, 0, Generation(2)) == State::Stale);
    assert!(registry.take(&permit, 0, Generation(2)) == State::Stale);
    assert!(registry.grant_one(&permit) == Some((0, Generation(1))));
    assert!(registry.cancel(&permit, 0, Generation(2)) == State::Stale);
    assert!(registry.take(&permit, 0, Generation(2)) == State::Stale);
    assert!(registry.take(&permit, 0, Generation(1)) == State::Granted(Generation(1)));
    assert!(registry.take(&permit, 0, Generation(1)) == State::Gone);
    assert!(registry.try_arm(&permit, 0, Generation(2)).is_ok());
    assert!(registry.cancel(&permit, 0, Generation(2)) == State::Waiting);
    assert!(registry.cancel(&permit, 0, Generation(2)) == State::Gone);
    assert!(registry.take(&permit, 0, Generation(2)) == State::Gone);
}
