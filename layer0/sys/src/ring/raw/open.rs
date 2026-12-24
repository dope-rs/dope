use crate::ring;

/// a plan that can open a ring
///
/// # Safety
///
/// the queues belong to the kernel returned with them
pub unsafe trait Open<K> {
    fn plan(&self) -> &ring::Plan;
    fn open(&self) -> Result<(K, ring::raw::Queues), ring::Refuse>;
}

// SAFETY: `Kernel::open` returns its own queues
unsafe impl<K: ring::raw::Kernel> Open<K> for ring::Plan {
    fn plan(&self) -> &ring::Plan {
        self
    }

    fn open(&self) -> Result<(K, ring::raw::Queues), ring::Refuse> {
        K::open(self)
    }
}
