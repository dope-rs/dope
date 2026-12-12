use std::{mem, net};

use dope_sys::io::socket::addr;
use o3::{base::cell::region, buffer::bytes::scope};

use crate::io::datagram;

pub enum Decoded<'d> {
    Packet {
        source: net::SocketAddr,
        payload: datagram::Received<'d>,
    },
    Address {
        error: addr::Error,
        buffer: datagram::Received<'d>,
    },
    Rejected(datagram::Failure<'d>),
    Truncated(datagram::Failure<'d>),
}

impl<'d> Decoded<'d> {
    pub fn decode(buffer: datagram::Received<'d>) -> Self {
        region::Seed::scope(&mut (), |seed, ()| {
            let owner = scope::Owner::new(buffer, seed);
            match datagram::Projection::parse(owner.view()) {
                datagram::Projection::Packet { source, payload } => Self::Packet {
                    source,
                    payload: owner.project(payload),
                },
                datagram::Projection::Address(error) => Self::Address {
                    error,
                    buffer: owner.into_inner(),
                },
                datagram::Projection::Rejected(cause) => {
                    Self::Rejected(datagram::Failure::new(owner.into_inner(), cause))
                }
                datagram::Projection::Truncated(cause) => {
                    Self::Truncated(datagram::Failure::new(owner.into_inner(), cause))
                }
            }
        })
    }
}

const _: () = assert!(
    mem::size_of::<Decoded<'static>>()
        == mem::size_of::<(net::SocketAddr, datagram::Received<'static>)>()
);
const _: () = assert!(mem::size_of::<Decoded<'static>>() <= 7 * mem::size_of::<usize>());
