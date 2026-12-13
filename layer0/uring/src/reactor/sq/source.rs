use dope_sys::io::request::{Context, Source};

use crate::{Backend, reactor::sq};

impl<C: Context> Source<C> for Backend {
    type Target = sq::Fixed;
}
