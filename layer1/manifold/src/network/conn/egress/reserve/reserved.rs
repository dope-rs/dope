pub struct Reserved<S>(pub(super) S);

impl<S> Reserved<S> {
    pub(crate) fn get(&self) -> &S {
        &self.0
    }

    pub(crate) fn into_inner(self) -> S {
        self.0
    }
}
