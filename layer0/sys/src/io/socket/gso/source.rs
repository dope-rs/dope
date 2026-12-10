use crate::io::socket::gso::Mode;

/// Native segmentation ownership.
pub trait Source {
    type Mode: Mode;
}
