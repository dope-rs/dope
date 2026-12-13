use std::num::NonZero;

use o3::{
    buffer,
    mem::{Lease, Return, lease::Open},
};

use crate::engine::admit::Issued;

type Output<R> = buffer::raw::Output<(Lease<R, Open>, u32)>;

pub trait Complete {
    fn complete(self);
}

impl<R: Return<Item: buffer::raw::Target>> Complete
    for Issued<(), (), (&mut Output<R>, NonZero<usize>)>
{
    fn complete(self) {
        let ((), (), (output, amount)) = self.into_parts();
        unsafe { output.complete(amount) };
    }
}
