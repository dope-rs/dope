use crate::network::wire::send::{self, progress, reclaim};
use dope_core::io::transfer;

pub trait Proof: send::Store {
    type Credit: reclaim::Credit;
    const RETAINS_DIRECT_INPUT: bool;
    fn consumed<'a, I: send::Source<'a>>(input: &progress::Input<'a, I>) -> Self::Credit;
    fn complete(&mut self, sent: transfer::Len) -> Option<transfer::Len>;
}

impl Proof for () {
    type Credit = reclaim::Exact;
    const RETAINS_DIRECT_INPUT: bool = true;

    fn consumed<'a, I: send::Source<'a>>(_: &progress::Input<'a, I>) -> reclaim::Exact {
        reclaim::Exact
    }

    fn complete(&mut self, sent: transfer::Len) -> Option<transfer::Len> {
        Some(sent)
    }
}

impl<S: send::Consume> Proof for S {
    type Credit = transfer::Len;
    const RETAINS_DIRECT_INPUT: bool = false;

    fn consumed<'a, I: send::Source<'a>>(input: &progress::Input<'a, I>) -> transfer::Len {
        send::raw::credit(input.total, input.remaining())
    }

    fn complete(&mut self, sent: transfer::Len) -> Option<transfer::Len> {
        self.consume_max(sent);
        None
    }
}
