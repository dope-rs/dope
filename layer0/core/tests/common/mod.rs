use dope_core::{dope_sys::io::socket::route::count::Count, io::datagram};
use std::io;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4, UdpSocket};

use dope_core::driver::route::{FrameworkTag, Route, Tag, kind::Any};
use dope_core::driver::settings::{Config, Resource, claim, errors};
use dope_core::{dope_sys::io::reactor::event::Report, io::socket};
use dope_test::reclaim::Events;
use dope_test::setup::profile;
use o3::buffer::{
    bytes::bounded::Value,
    resident::Domain,
    storage::{self, provided},
};

pub mod contract;
pub mod driver;
pub mod file;
pub mod route;
pub mod thread;
pub mod wake;

pub const UDP_CFG: Config = Config::for_profile::<profile::Datagram<2, 8>>();
pub const FRAMEWORK: Route = FrameworkTag::<Any>::ROUTE;
pub const DATAGRAM: socket::Config<false, ()> = socket::Config::for_datagram(None);
pub const LOCALHOST: SocketAddr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0));

#[derive(Default)]
pub struct Udp(Option<datagram::Group>);

#[derive(Debug)]
pub enum Bind {
    Group(datagram::Error),
    Socket,
    Duplicate(io::Error),
}

impl Udp {
    pub fn try_bind(&mut self) -> Result<(UdpSocket, datagram::Lease<'_>), Bind> {
        let group = self
            .0
            .insert(datagram::Group::bind::<false>(LOCALHOST, Count::MIN).map_err(Bind::Group)?);
        let observer = group
            .sockets()
            .next()
            .ok_or(Bind::Socket)?
            .try_clone_to_owned()
            .map_err(Bind::Duplicate)?;
        let (_, lease) = group.entries().next().ok_or(Bind::Socket)?;
        Ok((observer.into(), lease))
    }
}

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
