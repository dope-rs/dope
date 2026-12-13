pub mod contract;
pub mod manifold;
pub mod scenario;

mod buffer;
pub mod observed;
pub mod oneshot;
pub mod requests;
mod sequence;

pub use buffer::Buffer;
pub use sequence::Sequence;

use dope_core::driver::route::{Identity, KeyTag, SLOT_MASK};
use dope_manifold::client::attempt::queue::mailbox::Domain;
use dope_manifold::network::listener::{
    conn,
    handler::Application,
    native::{Fixed, Policy},
};
use dope_net::tcp::Tcp;
use o3::{
    base::{cell::region, num::bounded},
    depot::queue::tagged::entry,
};
use {
    dope_core::ring::{Engine, Spec},
    o3::buffer::{
        bytes::bounded::Value,
        storage::{self, provided},
    },
};

type Source<'s, 'd, C, ID = KeyTag<0>> = &'s Domain<'d, Tcp, C, (), ID>;
type Path<const ID: u8 = 0> = <KeyTag<ID> as Identity>::Path;
type RegistrationError = entry::Error<bounded::raw::U32<1, { SLOT_MASK as u32 }>>;
type Open = provided::raw::Open;
type Received<'d, A = Open> =
    Value<provided::raw::Slice<&'d mut [u8], provided::raw::Owner<'d, A, ()>>>;
type Shared<'d, A = Open> = Value<storage::Shared<provided::raw::Owner<'d, A, ()>>>;

pub(crate) fn route(seed: region::Seed<'_, ((), ())>) -> region::Seed<'_, Path> {
    seed.split().1.split().1.rank::<0>()
}

type Context<'a, 'w, 'd, ID, A> = conn::Ctx<
    'a,
    'w,
    'd,
    conn::Bundle<
        'd,
        ID,
        <A as Application<'w, 'd, ID>>::Wire,
        <A as Application<'w, 'd, ID>>::Egress,
        <A as Application<'w, 'd, ID>>::EgressTag,
        <A as Application<'w, 'd, ID>>::EgressMode,
        <<A as Application<'w, 'd, ID>>::Native as Policy>::Connection<'d>,
    >,
>;

type Reported = <Engine as Spec>::Reported;
