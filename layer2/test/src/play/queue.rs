use crate::play;

/// what the kernel holds of our sends for one peer: one at a time, whole, until the peer takes it
#[derive(Clone, Copy)]
pub struct Queue<'n>(pub play::Slot<'n>);

impl Queue<'_> {
    /// from now on; without it a peer takes whatever comes
    pub fn begin(self) {
        let mut state = self.0.net.0.borrow_mut();
        state.peers.entry(self.0.at).or_default().queue = Some(0);
    }

    /// bytes that lie there, and whether another send waits behind them
    pub fn held(self) -> (usize, bool) {
        use crate::play::What;
        let state = self.0.net.0.borrow();
        let peer = state.peers.get(&self.0.at);
        let waits = state.find(self.0.at, &[What::Send]).is_some();
        (peer.and_then(|peer| peer.queue).unwrap_or_default(), waits)
    }

    /// the peer takes all but `left` bytes; a send that waits is tried again at the end of the next enter
    pub fn takes(self, left: usize) {
        let mut state = self.0.net.0.borrow_mut();
        if let Some(peer) = state.peers.get_mut(&self.0.at) {
            peer.queue = peer.queue.map(|held| held.min(left));
        }
    }

    /// bytes that the peer has sent and nobody has received
    pub fn unread(self) -> usize {
        let state = self.0.net.0.borrow();
        let peer = state.peers.get(&self.0.at);
        peer.map_or(0, |peer| peer.said.len())
    }
}
