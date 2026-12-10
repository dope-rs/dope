use crate::network::wire::send::{self, progress::Input, reclaim};
use dope_core::io::transfer::{self, progress};
use std::marker::PhantomData;

pub trait Proof: send::Store {
    type Credit: reclaim::Credit;
    type Completed: reclaim::raw::Completion;
    const RETAINS_DIRECT_INPUT: bool;
    fn consumed<'a, I: send::Source<'a>>(input: &Input<'a, I>) -> Self::Credit;
}

impl Proof for () {
    type Credit = reclaim::Exact;
    type Completed = progress::raw::Confirmed;
    const RETAINS_DIRECT_INPUT: bool = true;

    fn consumed<'a, I: send::Source<'a>>(_: &Input<'a, I>) -> reclaim::Exact {
        reclaim::Exact
    }
}

impl<S: send::Consume> Proof for S {
    type Credit = transfer::Len;
    type Completed = PhantomData<S>;
    const RETAINS_DIRECT_INPUT: bool = false;

    fn consumed<'a, I: send::Source<'a>>(input: &Input<'a, I>) -> transfer::Len {
        send::raw::credit(input.total, input.remaining())
    }
}
