use crate::resource;

/// an opened resource: its handle, the host's part, and what is mounted
pub struct Opened<'d, R: resource::Resource, I> {
    pub handle: R,
    pub part: R::Part<'d>,
    pub door: R::Door<'d, I>,
}
