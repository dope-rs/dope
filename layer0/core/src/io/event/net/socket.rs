use std::mem;

use dope_sys::io::socket::Create;

#[derive(Clone, Copy, Debug)]
pub enum Failure {
    Create(Create),
    Retired,
}

impl From<Create> for Failure {
    fn from(error: Create) -> Self {
        Self::Create(error)
    }
}

const _: () = {
    assert!(mem::size_of::<Failure>() == mem::size_of::<Create>());
    assert!(mem::align_of::<Failure>() == mem::align_of::<Create>());
};
