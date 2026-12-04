pub const PAYLOAD: &[u8] = b"pending";

#[pin_project::pin_project]
#[derive(dope::Application)]
pub struct App<A, B> {
    #[pin]
    #[app]
    pub(crate) first: A,
    #[pin]
    #[app]
    pub(crate) second: B,
}
