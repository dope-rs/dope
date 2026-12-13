use std::num::NonZero;

use o3::{buffer, mem::Return};

use crate::engine::admit::Issued;

pub trait Complete {
    fn complete(self);
}

impl<R: Return<Item: buffer::raw::Target>> Complete
    for Issued<(), (), (&mut buffer::raw::Output<R>, NonZero<usize>)>
{
    fn complete(self) {
        let ((), (), (output, amount)) = self.into_parts();
        unsafe { output.complete(amount) };
    }
}
