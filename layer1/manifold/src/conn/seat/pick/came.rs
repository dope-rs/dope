use crate::conn;
use dope::timer;

/// unread input, and when the last of it landed
#[derive(Default)]
pub(crate) struct Came {
    pub(crate) text: conn::Kept,
    pub(crate) at: Option<timer::Tick>,
}

impl Came {
    pub(crate) fn put(&mut self, owner: conn::Owner<'_>, bytes: &[u8]) {
        self.at = Some(owner.now);
        self.text.put(owner, bytes);
    }

    pub(crate) fn take(&mut self, count: usize) {
        self.text.read(count);
        if self.text.is_empty() {
            self.at = None;
        }
    }
}
