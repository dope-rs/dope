//! Type-selected raw receive discard.

use dope_core::io::{transfer, transfer::Length as _};
use receive::mode;

use crate::network::wire::receive;

mod sealed;

pub use sealed::state::State;

/// Storage and operations selected by a wire's raw receive capability.
/// Wires select a capability marker rather than supplying policy objects.
pub trait Policy: mode::Flag {
    /// Per-connection discard state selected by this capability.
    type State;

    /// Initial discard state.
    const STATE: Self::State;

    /// Starts discarding an exact raw prefix.
    fn begin(state: &mut Self::State, prefix: transfer::NonZero) -> Start;

    /// Reports whether the connection still owns an incomplete raw prefix.
    fn is_pending(state: &Self::State) -> bool;

    /// For fully consumed input, returns whether this call finished an active prefix.
    fn consume(state: &mut Self::State, bytes: &mut crate::Received<'_>) -> Option<bool>;
}

/// Exact outcome of starting a raw-prefix discard.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Start {
    Started,
    Busy,
    Closing,
    Unsupported {
        /// Exact raw-prefix length rejected by this capability.
        requested: transfer::NonZero,
    },
}

impl Policy for mode::Disabled {
    type State = ();

    const STATE: Self::State = ();

    fn begin(state: &mut Self::State, prefix: transfer::NonZero) -> Start {
        let () = *state;
        Start::Unsupported { requested: prefix }
    }

    fn is_pending(_: &Self::State) -> bool {
        false
    }

    fn consume(state: &mut Self::State, bytes: &mut crate::Received<'_>) -> Option<bool> {
        let () = *state;
        bytes.len().is_zero().then_some(false)
    }
}

impl Policy for mode::Enabled {
    type State = State;

    const STATE: State = State { remaining: None };

    fn begin(state: &mut State, prefix: transfer::NonZero) -> Start {
        if state.remaining.is_some() {
            return Start::Busy;
        }
        state.remaining = Some(prefix);
        Start::Started
    }

    fn is_pending(state: &State) -> bool {
        state.remaining.is_some()
    }

    fn consume(state: &mut State, bytes: &mut crate::Received<'_>) -> Option<bool> {
        if let Some(limit) = state.remaining {
            state.consume(bytes, limit)
        } else {
            bytes.len().is_zero().then_some(false)
        }
    }
}

const _: () = {
    use std::mem;

    assert!(mem::size_of::<<mode::Disabled as Policy>::State>() == 0);
    assert!(
        mem::size_of::<<mode::Enabled as Policy>::State>() == mem::size_of::<transfer::NonZero>()
    );
    assert!(mem::size_of::<Start>() == 2 * mem::size_of::<transfer::NonZero>());
};
