use dope_manifold::app::creation::Error;
use dope_net::{BindingError, Resource};
use o3::{alloc, depot::queue::tagged};

#[test]
fn map_errors() {
    let cause = alloc::Error::Overflow;
    assert!(matches!(
        Error::from(Resource::Allocation(cause)),
        Error::Allocation(alloc::Error::Overflow)
    ));
    assert!(matches!(
        Error::from(Resource::Queue(cause)),
        Error::Queue(tagged::Error::Allocation(alloc::Error::Overflow))
    ));
    assert!(matches!(
        Error::from(Resource::Credit(cause)),
        Error::Credit(alloc::Error::Overflow)
    ));
    assert!(matches!(
        Error::from(Resource::Binding(BindingError::AlreadyBound)),
        Error::Binding(BindingError::AlreadyBound)
    ));
    assert!(matches!(
        Error::from(Resource::Exhausted(alloc::Exhausted)),
        Error::Exhausted(alloc::Exhausted)
    ));
}
