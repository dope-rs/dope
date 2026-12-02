mod proof;
use dope_core::io::transfer;
pub(crate) use proof::Proof;

pub trait Policy: Proof {
    type Credit: Copy;
    fn empty() -> Self::Credit;
    fn consumed(amount: transfer::Len) -> Self::Credit;
    fn immediate(credit: Self::Credit) -> transfer::Len;
    fn advance(credit: Self::Credit) -> Advance {
        if Self::immediate(credit).is_zero() {
            Advance::Idle
        } else {
            Advance::Ready
        }
    }
    const RETAINS_DIRECT_INPUT: bool;
}

pub enum OnSubmit {}
pub enum OnComplete {}
#[derive(Clone, Copy, Default)]
pub struct Exact;

#[must_use]
#[repr(u8)]
pub enum Advance {
    Idle,
    Ready,
}

impl Proof for OnSubmit {}
impl Proof for OnComplete {}

impl Policy for OnSubmit {
    type Credit = transfer::Len;
    fn empty() -> Self::Credit {
        transfer::Len::ZERO
    }
    fn consumed(amount: transfer::Len) -> Self::Credit {
        amount
    }
    fn immediate(consumed: transfer::Len) -> transfer::Len {
        consumed
    }
    const RETAINS_DIRECT_INPUT: bool = false;
}

impl Policy for OnComplete {
    type Credit = Exact;
    fn empty() -> Self::Credit {
        Exact
    }
    fn consumed(_: transfer::Len) -> Self::Credit {
        Exact
    }
    fn immediate(Exact: Self::Credit) -> transfer::Len {
        transfer::Len::ZERO
    }
    const RETAINS_DIRECT_INPUT: bool = true;
}
