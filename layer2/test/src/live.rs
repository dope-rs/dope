use std::cell;

/// counts one more until dropped
pub struct Live<'a>(&'a cell::Cell<u32>);

impl<'a> Live<'a> {
    pub fn new(count: &'a cell::Cell<u32>) -> Self {
        count.update(|count| count + 1);
        Self(count)
    }
}

impl Drop for Live<'_> {
    fn drop(&mut self) {
        self.0.update(|count| count - 1);
    }
}
