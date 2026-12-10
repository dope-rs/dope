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

use dope_core::driver::route::KeyTag;
use dope_manifold::client::attempt::queue::mailbox::Domain;
use dope_manifold::network::listener::{
    conn,
    handler::Application,
    native::{Fixed, Policy},
};
use dope_net::tcp::Tcp;
use {
    dope_core::{dope_sys::table::token::host, driver::retained::flight::Arena},
    o3::buffer::{
        bytes::bounded::Value,
        storage::{self, provided},
    },
};

type Source<'s, 'd, C, ID = KeyTag<0>> = &'s Domain<'d, Tcp, C, (), ID>;
type Received<'d> = Value<provided::raw::Slice<&'d mut [u8], provided::raw::Owner<'d, ()>>>;
type Shared<'d> = Value<storage::Shared<provided::raw::Owner<'d, ()>>>;

type Context<'a, 'w, 'd, ID, A> = conn::Ctx<
    'a,
    'w,
    'd,
    ID,
    <A as Application<'w, 'd, ID>>::Wire,
    <A as Application<'w, 'd, ID>>::Egress,
    <A as Application<'w, 'd, ID>>::EgressTag,
    <A as Application<'w, 'd, ID>>::EgressMode,
    <<A as Application<'w, 'd, ID>>::Native as Policy>::Connection<'d>,
>;

type Reported = <Arena as host::raw::Drain>::Reported;
