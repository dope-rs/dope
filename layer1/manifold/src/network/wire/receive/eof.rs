use dope_core::driver::receive::Target;
use dope_core::driver::route::Identity;

use crate::network::wire::{self, receive, terminal};

/// EOF completes without inspecting wire state.
pub enum Clean {}

/// EOF is classified from the exact wire connection state.
pub enum State {}

/// Stateful EOF classification owned by a receive policy.
pub trait Eof<W: wire::Spec<Receive = Self>>: receive::Policy<W, Eof = State> {
    fn eof<'w, 'd: 'w, ID: Identity + 'w>(
        wire: &mut W::Connection<'w, ID>,
        end: terminal::Send<'_, 'd, terminal::Error<'w, W>, impl Target<'d>>,
    ) where
        W: 'w;
}
