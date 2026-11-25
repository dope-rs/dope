use dope_sys::{engine::Complete, probe::Stopped};

mod cqe;
use cqe::Envelope;
use o3::mem::slot;

use crate::{
    Engine, Events,
    driver::{life::native::resolver::Resolver, receive::tokens, result::poll::fault},
    io,
};

type Rejected<'d> = Stopped<Option<tokens::Token<'d, <Engine as Complete>::Pending>>, fault::Fault>;

pub(crate) fn resolve<'event, 'd, S>(
    root: &mut Resolver<'_, 'd, S>,
    entry: tokens::Entry<'d>,
    output: slot::Vacant<'event, io::Event<'d>>,
) -> Result<Option<slot::Occupied<'event, io::Event<'d>>>, Rejected<'d>> {
    Envelope::resolve(root.local, entry.decode::<Events, _>(), output).map_err(Rejected::from)
}

pub(crate) fn reclaim<'d, S>(
    root: &mut Resolver<'_, 'd, S>,
    entry: tokens::Entry<'d>,
) -> Result<(), Rejected<'d>> {
    Envelope::reclaim(root.local, entry.decode::<Events, _>()).map_err(Rejected::from)
}
