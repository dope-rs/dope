pub mod common;
mod isolated;
mod reactor;
mod retire;

use common::{cancel::Context, slots::inputs::Physical};
use dope_kqueue::{
    reactor::{input::sealed::registry::Kind, read},
    store::record::Row,
};
use std::num::NonZeroUsize;

type Entry =
    Row<NonZeroUsize, Physical, Kind<(Option<<Context as read::Context>::Peer>, bool), ()>>;
