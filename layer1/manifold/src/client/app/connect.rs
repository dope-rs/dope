use dope_core::driver::{route::Identity, schedule::ready};

use crate::client::conn;

/// Delivers every connection-completion fact to the application.
pub enum Full {}

/// Delivers only the connected peer and connection-owned turn context.
pub enum Peer {}

pub trait Mode {
    type Activation<'source, 'd, ID: Identity, R, I>;
}

impl Mode for Full {
    type Activation<'source, 'd, ID: Identity, R, I> = conn::Activation<'source, 'd, ID, R>;
}

impl Mode for Peer {
    type Activation<'source, 'd, ID: Identity, R, I> = (I, conn::Id<'d, ID>, ready::Target<'d>);
}
