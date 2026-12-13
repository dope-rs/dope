use dope::core::io::datagram::payload::Payload;
use o3::{
    base::Either,
    buffer::{bytes::bounded::Suffix, write},
};
use std::pin::Pin;

pub mod endpoint;
pub mod memory;
pub mod mux;
pub mod receive;
pub mod routing;

pub trait Control<'d> {
    type View<'step>
    where
        Self: 'step,
        'd: 'step;

    fn root<'step>(owner: Pin<&'step mut Self>) -> Self::View<'step>
    where
        'd: 'step;
}

impl<'d, T: Unpin> Control<'d> for &mut T {
    type View<'step>
        = Pin<&'step mut T>
    where
        Self: 'step,
        'd: 'step;

    fn root<'step>(owner: Pin<&'step mut Self>) -> Self::View<'step>
    where
        'd: 'step,
    {
        Pin::new(&mut **owner.get_mut())
    }
}

type Output = Either<Vec<u8>, Either<write::raw::Footer<crate::Contributor>, Suffix>>;
type Queued = (Payload<Output>, endpoint::Destination);
