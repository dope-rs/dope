use std::task;

/// Host authority and branded outputs consumed by one readiness dispatch.
pub trait Context<H> {
    type Backend;
    type Failure;
    type Error: From<(task::Poll<()>, Self::Failure)>;

    fn backend(host: &mut H) -> &mut Self::Backend;
}
