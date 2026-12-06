use std::num;

use dope::core::driver::settings::{self, errors};
use dope::core::io::datagram::payload;
use dope::manifold;
use o3::base::time::Positive;

use crate::proto::cid::Rotation;
use crate::runtime::mux::builder;

#[derive(Clone, Copy)]
pub struct Config {
    pub max_conns: usize,
    pub outgoing_capacity: usize,
    pub outgoing_bytes_capacity: usize,
    pub packet_buffer_slots: u32,
    pub packet_buffer_bytes: u32,
    pub cid_rotation: Rotation,
    /// Optional absolute lifetime from each connection's initial admission to
    /// authenticated TLS completion. Packets, progress and Retry cannot extend it.
    /// `None` preserves the transport's existing idle-timeout policy.
    pub opening_lifetime: Option<Positive>,
}

/// Invalid relationship in an endpoint capacity plan.
///
/// This is a compact configuration error, not an I/O failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum Error {
    Capacity(builder::Error),
    OutgoingBytes {
        got: usize,
        min: usize,
    },
    Receive(errors::Config),
    PacketBytes {
        got: u32,
    },
    Extent(payload::ExtentError),
    OutgoingPrefix {
        packets: usize,
        bytes: usize,
        prefix: num::NonZero<u8>,
    },
    Datagram(manifold::ConfigError),
}

impl Config {
    /// Driver baseline for a QUIC endpoint with a validated datagram layout.
    pub const fn driver(receive: settings::Datagram) -> settings::Config {
        settings::Config::new(
            settings::QueueLayout::fixed::<256, 1024>(),
            settings::Schedule::DEFAULT,
            settings::FileSlots::fixed::<0, 16>(),
            receive.receive(),
            settings::Domain::ONE,
            settings::Progress::Prompt,
        )
    }
}
