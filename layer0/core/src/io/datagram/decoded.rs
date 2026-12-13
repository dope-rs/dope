use std::{mem, net};

use dope_sys::{
    io::socket::{addr, msg::Flags},
    memory::Receive,
};
use o3::buffer;

use crate::io::datagram::{Cause, Failure, Received};

pub enum Decoded<'d> {
    Packet {
        source: net::SocketAddr,
        payload: Received<'d>,
    },
    Address {
        error: addr::Error,
        buffer: Received<'d>,
    },
    Rejected(Failure<'d>),
    Truncated(Failure<'d>),
}

impl<'d> Decoded<'d> {
    pub(super) const MIN_LEN: usize = Receive::HEADER;

    pub fn decode(mut buffer: Received<'d>) -> Self {
        let bytes = buffer.as_ref();
        let actual = bytes.len();
        if actual < Self::MIN_LEN {
            return Self::Rejected(Failure::new(
                buffer,
                Cause::Frame {
                    actual,
                    required: Self::MIN_LEN,
                },
            ));
        }
        let name_len = u32::from_ne_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as usize;
        let data_len = u32::from_ne_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]) as usize;
        let flags = Flags::new(u32::from_ne_bytes([
            bytes[12], bytes[13], bytes[14], bytes[15],
        ]));
        let stored = actual - Self::MIN_LEN;
        if name_len > addr::CAPACITY {
            return Self::Truncated(Failure::new(
                buffer,
                Cause::Name {
                    actual: name_len,
                    capacity: addr::CAPACITY,
                },
            ));
        }
        if flags.is_truncated() {
            return Self::Truncated(Failure::new(
                buffer,
                Cause::Flags {
                    actual: flags.raw(),
                    payload: data_len,
                    stored,
                },
            ));
        }
        let Ok(payload) =
            buffer::raw::Input::try_select(&mut buffer, Self::MIN_LEN..Self::MIN_LEN + data_len)
        else {
            return Self::Rejected(Failure::new(
                buffer,
                Cause::Payload {
                    actual: data_len,
                    stored,
                },
            ));
        };
        let name = &payload.as_parts().0.as_ref()[Receive::PREFIX..Receive::PREFIX + name_len];
        let source = match addr::Internet::try_parse(name) {
            Ok(source) => source,
            Err(error) => return Self::Address { error, buffer },
        };
        buffer::raw::Store::project(payload);
        Self::Packet {
            source,
            payload: buffer,
        }
    }
}

const _: () = assert!(
    mem::size_of::<Decoded<'static>>() == mem::size_of::<(net::SocketAddr, Received<'static>)>()
);
const _: () = assert!(mem::size_of::<Decoded<'static>>() <= 7 * mem::size_of::<usize>());
