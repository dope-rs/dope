use std::cell;

thread_local! {
    static PAGE: cell::Cell<Option<Box<[u8]>>> = const { cell::Cell::new(None) };
}

/// the worker's page for the text of one record, borrowed for a turn
pub struct Plain(pub(super) Box<[u8]>);

impl Default for Plain {
    fn default() -> Self {
        use crate::wire::record::PLAIN;
        let page = PAGE.take();
        Self(page.unwrap_or_else(|| vec![0; PLAIN].into()))
    }
}

impl Drop for Plain {
    fn drop(&mut self) {
        use std::mem::take;
        PAGE.set(Some(take(&mut self.0)));
    }
}
