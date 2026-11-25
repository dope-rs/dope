use std::{cell::UnsafeCell, ptr};
use dope_net::link::egress::data;
use super::Frame;

pub(in crate::network::listener) type Home<T> = UnsafeCell<T>;

pub(in crate::network::listener) struct DirectSlot<'d, B: data::raw::Payload<'d>, K: Copy> {
    pub(in crate::network::listener) home: ptr::NonNull<Home<Frame<'d, B, K>>>,
}
