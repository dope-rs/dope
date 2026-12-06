use o3::buffer;

pub trait Access<S> {
    fn source(&self) -> &S
    where
        S: buffer::raw::Source;

    fn edit(&mut self) -> Edit<'_, S>;
}

impl<S> Access<S> for S {
    fn source(&self) -> &S {
        self
    }

    fn edit(&mut self) -> Edit<'_, S> {
        Edit::new(self)
    }
}

/// An exclusive source loan whose edits remain inside the ingress owner.
/// Codec implementations lend their source without exposing mutable access.
pub struct Edit<'a, S>(pub(in crate::client) &'a mut S);

impl<'a, S> Edit<'a, S> {
    pub fn new(source: &'a mut S) -> Self {
        Self(source)
    }
}
