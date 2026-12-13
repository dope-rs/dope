use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};

use dope_core::driver::route::{FrameworkTag, Route, Tag, kind::Any};
use dope_core::driver::settings::{Resource, claim, errors};
use dope_core::{dope_sys::io::reactor::event::Report, io::socket};
use dope_test::reclaim::Events;
use o3::buffer::{
    bytes::bounded::Value,
    resident::Domain,
    storage::{self, provided},
};

pub mod driver;
pub mod file;
pub mod wake;

pub mod contract;
pub mod rt;

pub const FRAMEWORK: Route = FrameworkTag::<Any>::ROUTE;
pub const DATAGRAM: socket::Config<false, ()> = socket::Config::for_datagram(None);
pub const LOCALHOST: SocketAddr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0));

type Owner<'d> = provided::raw::Owner<'d, provided::raw::Open, ()>;
type Received<'d> = Value<provided::raw::Slice<&'d mut [u8], Owner<'d>>>;
type Shared<'d> = Value<storage::Shared<Owner<'d>>>;
type Reported = <Events as Report>::Event;

pub struct Part<const N: usize>(pub claim::Claim);

impl<const N: usize> Resource for Part<N>
where
    [Domain; N]: Default,
{
    type Domains = [Domain; N];

    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        needs.include(self.0)
    }
}
