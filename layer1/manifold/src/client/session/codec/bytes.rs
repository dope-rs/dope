use o3::buffer::resident;

use crate::client::session::codec::{Codec, staging::Direct};

pub struct Bytes;

impl Codec for Bytes {
    type Staging = Direct;
    type State<'d> = ();
    type Storage<S> = S;

    fn staging(&self) -> Direct {
        Direct
    }

    fn input<'d, S>(&self, source: S, _: resident::Budget<'d>) -> (S, ()) {
        (source, ())
    }
}

const _: () = assert!(size_of::<Bytes>() == 0);
