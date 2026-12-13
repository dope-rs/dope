use crate::reactor::{read, ready::delivery::entry::Owned, retry};
use dope_sys::io::socket::accept;

/// Exact host identities and values carried by a native readiness completion.
pub trait Context: Sized {
    type Reader: read::Context;
    type Writer: retry::Context<
            Slots = <Self::Reader as read::Context>::Slots,
            Key = <Self::Reader as read::Context>::Key,
        >;
    type Outbound: Copy + Into<Owned<Self>>;
    type Handle;
    type Failure: From<accept::Error>;

    const LAST: <Self::Reader as read::Context>::Flow;
    const MORE: <Self::Reader as read::Context>::Flow;
}
