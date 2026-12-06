use std::mem::MaybeUninit;

use dope_core::{Backend, dope_sys::io::file, io::transfer};
use o3::{
    base::num,
    buffer::{self, bytes::bounded},
    mem::Return,
};

use crate::file::read::{Read, Watch};

pub struct Batch<R: Return>(pub(in crate::file::read) Watch<R>);

impl<R: Return<Item: buffer::raw::Target>> Batch<R> {
    pub fn events(&self) -> <Backend as file::raw::Directory>::Events<'_> {
        // SAFETY: private successful watch completion follows the matching terminal
        // CQ. Watch preparation discards any prior prefix; errors never yield Batch.
        unsafe {
            <Backend as file::raw::Directory>::watch_events(
                &self.0.file,
                self.0.output.item().as_ref(),
            )
        }
    }

    pub fn into_read(self) -> Watch<R> {
        self.0
    }
}

pub(in crate::file::read) fn remaining<R: Return<Item: buffer::raw::Target>>(
    request: &Read<R>,
) -> transfer::Len {
    use num::bounded::raw::U32;

    let output = request.output.item();
    let left = buffer::raw::Target::capacity(output) - output.as_ref().len();
    // SAFETY: the initialized prefix fits this request's admitted, stable capacity.
    transfer::Len::from(unsafe { U32::from_proven(left as u32) })
}

pub(in crate::file::read) fn initialized<R: Return<Item: buffer::raw::Target>, F, O>(
    request: &Read<R, F, O>,
) -> bounded::raw::Input<&[u8]> {
    // SAFETY: the private owner retains its admitted capacity, and initialized
    // length cannot exceed it. This borrow prevents resubmission or mutation.
    unsafe { bounded::raw::Input::new(request.output.item().as_ref()) }
}

pub(in crate::file::read) fn borrow<R: Return<Item: buffer::raw::Target>, F, O>(
    request: &mut Read<R, F, O>,
) -> (&F, bounded::Value<&mut [MaybeUninit<u8>]>, &O) {
    let output = request.output.item_mut();
    // SAFETY: admission retains this positive suffix through native access;
    // the read operation only initializes bytes and cannot change the backing.
    let output = bounded::Value::from_raw(unsafe {
        bounded::raw::Input::new(buffer::raw::Target::spare(output))
    });
    (&request.file, output, &request.offset)
}
