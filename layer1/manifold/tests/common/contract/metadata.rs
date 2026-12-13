use std::cell::Cell;

pub struct Counted<'a>(pub &'a Cell<Option<u32>>);

impl Drop for Counted<'_> {
    fn drop(&mut self) {
        self.0
            .set(self.0.get().and_then(|count| count.checked_add(1)));
    }
}
