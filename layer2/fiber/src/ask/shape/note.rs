use dope::queue;

pub trait Note<E> {
    fn note(&self, from: usize, sheet: &mut queue::Space<'_>) -> Result<Option<usize>, E>;
}
