use crate::app::receive::{Borrowed, Retained, Scoped};
use o3::buffer::resident;

pub trait Marker {
    type Domains: Default;
}

impl Marker for Borrowed {
    type Domains = ();
}

impl Marker for Scoped {
    type Domains = resident::Domain;
}

impl Marker for Retained {
    type Domains = ();
}
