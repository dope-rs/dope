use std::num::NonZero;

use o3::{
    buffer,
    mem::{Return, slot},
};

use crate::engine::admit::Issued;

pub trait Complete {
    type Output;

    fn complete(self) -> Self::Output;
}

impl<'a, T: Copy> Complete for Issued<(), (), slot::Vacant<'a, T>> {
    type Output = slot::Occupied<'a, T>;

    fn complete(self) -> Self::Output {
        let ((), (), output) = self.into_parts();
        unsafe { slot::raw::Guard::assume_init(output) }
    }
}

impl<R: Return<Item: buffer::raw::Target>> Complete
    for Issued<(), (), (&mut buffer::raw::Output<R>, NonZero<usize>)>
{
    type Output = ();

    fn complete(self) {
        let ((), (), (output, amount)) = self.into_parts();
        unsafe { output.complete(amount) };
    }
}
