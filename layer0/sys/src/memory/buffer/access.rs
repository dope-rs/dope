/// Keeps receive issuance and release notifications in their original driver.
pub trait Access<Root, Exhausted> {
    type Capacity;

    fn owners(&self) -> Root;
    fn buffer_len(&self) -> Self::Capacity;
    fn release(&self);
    fn try_exhaust(&self) -> Option<Exhausted>;
}
