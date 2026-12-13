use dope_core::driver::route::{Identity, KeyTag};
use o3::depot::queue::indexed::slab::Ticket;

use crate::{client::attempt, network::conn::pool};

/// Retains one exact generation until commit or cancellation.
#[must_use = "an attempt lease must be committed or cancelled"]
pub struct Lease<'source, 'd, T: dope_net::Transport, ID: Identity = KeyTag<0>> {
    pub(super) held:
        Ticket<'source, attempt::StreamTarget<T>, pool::Key<'d, ID>, attempt::Tag<'d, ID>>,
}

impl<'source, 'd, T: dope_net::Transport, ID: Identity> Lease<'source, 'd, T, ID> {
    pub fn id(&self) -> attempt::Id<'d, ID> {
        attempt::Id {
            handle: self.held.key(),
        }
    }

    /// Transfers a connected attempt to its connection owner.
    pub fn commit(self) {
        self.held.commit();
    }

    pub fn cancel(self) {}
}
