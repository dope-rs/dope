#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd, dope_gen::WorkGraph)]
#[work(core = ::dope_core)]
#[repr(u8)]
pub enum Slot {
    Zero,
    One,
    Two,
    Three,
}
