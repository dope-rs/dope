use dope_sys::table::permit::{Create as _, Queue as _, Source, State};
use dope_uring::Backend;
use o3::base::num::{Epoch, Generation};

#[test]
fn grants_in_order() {
    let permit = <<Backend as Source>::Queue<Generation, u32>>::try_acquire()
        .expect("native receive permits are available");
    let registry = <<Backend as Source>::Queue<Generation, u32>>::try_new(4)
        .expect("the four-entry permit registry must allocate");

    let epoch = Generation::INITIAL;
    assert!(registry.arm(&permit, 2, epoch).is_ok());
    assert!(registry.arm(&permit, 0, epoch).is_ok());
    assert!(registry.arm(&permit, 3, epoch).is_ok());
    assert_eq!(registry.cancel(&permit, 0, epoch), State::Waiting);
    assert_eq!(registry.grant_one(&permit), Some((2, epoch)));
    assert_eq!(registry.grant_one(&permit), Some((3, epoch)));
    assert!(registry.grant_one(&permit).is_none());
    assert_eq!(registry.cancel(&permit, 2, epoch), State::Granted);
    assert_eq!(registry.take(&permit, 3, epoch), State::Granted);
}

#[test]
fn take_is_exact() {
    let permit = <<Backend as Source>::Queue<Epoch, u32>>::try_acquire()
        .expect("native receive permits are available");
    let registry = <<Backend as Source>::Queue<Epoch, u32>>::try_new(1)
        .expect("the one-entry permit registry must allocate");

    let first = Epoch::INITIAL;
    let next = first.checked_add(1_u64 << 32).expect("distinct high bits");
    assert!(registry.arm(&permit, 0, first).is_ok());
    assert_eq!(registry.arm(&permit, 0, first), Err(State::Waiting));
    assert_eq!(registry.arm(&permit, 0, next), Err(State::Stale));
    assert_eq!(registry.cancel(&permit, 0, next), State::Stale);
    assert_eq!(registry.take(&permit, 0, next), State::Stale);
    assert_eq!(registry.grant_one(&permit), Some((0, first)));
    assert_eq!(registry.cancel(&permit, 0, next), State::Stale);
    assert_eq!(registry.take(&permit, 0, next), State::Stale);
    assert_eq!(registry.arm(&permit, 0, first), Err(State::Granted));
    assert_eq!(registry.take(&permit, 0, first), State::Gone);
    assert!(registry.arm(&permit, 0, next).is_ok());
    assert_eq!(registry.cancel(&permit, 0, next), State::Waiting);
    assert_eq!(registry.cancel(&permit, 0, next), State::Gone);
}
