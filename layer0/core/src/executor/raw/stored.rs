#[pin_project::pin_project(project_ref = StoredRef)]
#[repr(C)]
pub(crate) struct Stored<S, P> {
    #[pin]
    pub(crate) app: S,
    pub(crate) park: P,
}
