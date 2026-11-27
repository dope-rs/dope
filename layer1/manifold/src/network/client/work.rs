use dope_core::driver::route::indices;

#[derive(Clone, Copy, Eq, PartialEq, dope_gen::WorkGraph)]
#[work(core = ::dope_core)]
#[repr(u8)]
pub(super) enum Work {
    Discovery,
    Retirement,
}

pub(super) enum Task {
    Discovery,
    Retirement(indices::SlotIndex),
}
