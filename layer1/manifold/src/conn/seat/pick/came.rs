use dope::timer;
use o3::data::bytes;

/// how much memory it keeps when all is read
const ROOM: usize = 256;

/// unread input, and when the last of it landed
#[derive(Default)]
pub(crate) struct Came {
    pub(crate) rest: bytes::Rest<Vec<u8>>,
    pub(crate) at: Option<timer::Tick>,
}

impl Came {
    pub(crate) fn put(&mut self, bytes: &[u8], now: timer::Tick) {
        self.at = Some(now);
        self.rest.put(bytes);
    }

    pub(crate) fn take(&mut self, count: usize) {
        self.rest.take(count);
        if self.rest.as_ref().is_empty() {
            self.at = None;
            if self.rest.capacity() > ROOM {
                self.rest = bytes::Rest::default();
            }
        }
    }
}
