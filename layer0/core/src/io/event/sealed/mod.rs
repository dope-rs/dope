use std::mem::MaybeUninit;

pub(super) mod member;

#[repr(C)]
struct Payload<T> {
    tag: u8,
    value: MaybeUninit<T>,
}
