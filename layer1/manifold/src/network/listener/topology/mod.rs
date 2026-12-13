use crate::network::{
    conn::pool::change,
    listener::{self, IOV_CAP, conn},
};

mod install;
mod layout;
mod prepared;
mod spec;

pub use install::Install;
pub use layout::Layout;
pub use prepared::Prepared;
pub use spec::Spec;

type Storage<'d, ID, B, K, M> = change::Storage<
    'd,
    ID,
    listener::Payload<'d, ID, B, K>,
    (),
    IOV_CAP,
    listener::Reserve<M>,
    conn::Control<'d, ID, B, K>,
>;

pub struct Bundle<ID, A, E>(crate::Family<(ID, A, E)>);

impl<ID, A, E> crate::Sealed for Bundle<ID, A, E> {}
