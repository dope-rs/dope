use dope::{file, queue};
use std::mem;

pub(super) struct Pages(pub(super) queue::Room);

impl dope_test::Stock for Pages {
    type Bed<'d> = [mem::MaybeUninit<file::Job<queue::Loan<'d, (), queue::Page<'d>>>>; 2];
}
