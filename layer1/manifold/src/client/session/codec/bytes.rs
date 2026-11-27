use o3::buffer::{self, resident};

use crate::client::session::codec::{Codec, staging::Direct, storage::Edit};

pub struct Bytes;

impl Codec for Bytes {
    type Staging = Direct;
    type State<'d> = ();
    type Storage<S> = S;

    fn staging(&self) -> Direct {
        Direct
    }

    fn state<'d>(&self, _: resident::Budget<'d>) {}

    fn storage<'d, S>(&self, source: S, _: &()) -> S {
        source
    }

    fn source<S: buffer::raw::Source>(storage: &S) -> &S {
        storage
    }

    fn edit<S>(storage: &mut S) -> Edit<'_, S> {
        Edit::new(storage)
    }
}

const _: () = assert!(size_of::<Bytes>() == 0);
