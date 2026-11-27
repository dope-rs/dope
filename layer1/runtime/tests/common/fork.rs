pub struct Owner<'a> {
    pub drops: &'a mut Option<usize>,
    pub value: u64,
}

impl Drop for Owner<'_> {
    fn drop(&mut self) {
        *self.drops = self.drops.and_then(|drops| drops.checked_add(1));
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct Rejected(pub u64);
