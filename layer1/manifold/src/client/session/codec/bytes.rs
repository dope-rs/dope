use o3::buffer::resident;

use crate::client::session::codec::{Codec, staging::Direct};

pub struct Bytes;

impl Codec for Bytes {
    type Staging = Direct;
    type State<'d, P: resident::Payer> = ();
    type Storage<S> = S;

    fn staging(&self) -> Direct {
        Direct
    }

    fn input<'d, S, P: resident::Payer>(&self, source: S, _: resident::Budget<'d, P>) -> (S, ()) {
        (source, ())
    }
}

const _: () = assert!(size_of::<Bytes>() == 0);
