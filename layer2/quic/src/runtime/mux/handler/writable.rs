use std::mem;

pub struct On;
pub struct Off;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Receipt {
    Idle,
    Ready,
}

/// Coalesces retry interest until its owner explicitly consumes the receipt.
pub trait Interest: Sized {
    type State;
    const EMPTY: Self::State;

    fn exchange(state: &mut Self::State, next: Receipt) -> Receipt;
    fn is_pending(state: &Self::State) -> bool;
}

impl Interest for On {
    type State = bool;
    const EMPTY: Self::State = false;

    fn exchange(state: &mut Self::State, next: Receipt) -> Receipt {
        if mem::replace(state, next == Receipt::Ready) {
            Receipt::Ready
        } else {
            Receipt::Idle
        }
    }

    fn is_pending(state: &Self::State) -> bool {
        *state
    }
}

impl Interest for Off {
    type State = ();
    const EMPTY: Self::State = ();

    fn exchange(_: &mut Self::State, _: Receipt) -> Receipt {
        Receipt::Idle
    }

    fn is_pending(_: &Self::State) -> bool {
        false
    }
}
