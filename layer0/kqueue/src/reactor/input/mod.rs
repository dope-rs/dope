use crate::{reactor::read, table::change};
pub use arm::Arm;
pub(crate) use sealed::Key;
use sealed::Kind;

use crate::store::change::Id;

mod arm;
pub mod sealed;

type File<C> = Id<<<C as read::Context>::Slots as change::Slots>::Physical>;
type Request<C> = Kind<
    (
        Option<<C as read::Context>::Peer>,
        <C as read::Context>::Flow,
    ),
    <C as read::Context>::Datagram,
>;
