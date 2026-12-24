use dope_manifold::io;

pub trait Note<E> {
    fn note(&self, from: usize, sheet: &mut io::Space<'_, io::Apart>) -> Result<Option<usize>, E>;
}
