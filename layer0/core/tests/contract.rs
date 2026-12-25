pub mod common;
pub mod suite;

#[test]
fn talk() {
    use crate::suite::stream;
    stream::talk::<native::Engine>();
}

#[test]
fn ends() {
    use crate::suite::stream;
    stream::ends::<native::Engine>();
}

#[test]
fn doors() {
    use crate::suite::stream;
    stream::doors::<native::Engine>();
}

#[test]
fn order() {
    use crate::suite::stream;
    stream::order::<native::Engine>();
}

#[test]
fn accept() {
    use crate::suite::accept::check;
    check::<native::Engine>();
}

#[test]
fn buffers() {
    use crate::suite::buffers::check;
    check::<native::Engine>();
}

#[test]
fn devices() {
    use crate::suite::device::check;
    check::<native::Engine>();
}

#[test]
fn files() {
    use crate::suite::files::check;
    check::<native::Engine>();
}
