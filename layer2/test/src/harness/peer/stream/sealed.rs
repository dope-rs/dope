use std::os::fd::AsFd as _;

use dope_core::{
    Backend, Errno,
    dope_sys::io::{
        poll,
        socket::{self, msg},
    },
    io::transfer,
};
use o3::depot::array;

use crate::harness::peer::{Error, Stream};

pub(super) fn send(
    stream: &Stream<'_>,
    input: &[&[u8]],
    count: array::Len<8>,
) -> Result<usize, Error> {
    const { assert!(8 <= <Backend as socket::Socket>::MAX_IOVECS) };
    let mut vectors = [msg::Iovec::empty(); 8];
    let mut left = transfer::MAX_BYTES;
    for (vector, bytes) in count.prefix_mut(&mut vectors).iter_mut().zip(input) {
        let len = bytes.len().min(left);
        *vector = msg::Iovec::from_slice(&bytes[..len]);
        left -= len;
    }
    if left == transfer::MAX_BYTES {
        return Ok(0);
    }
    let mut header = msg::Header::new();
    header.bind(count.prefix(&vectors));
    stream.io(
        poll::Entry::writable(stream.socket.as_fd()),
        stream.write.get(),
        || {
            // SAFETY: the admitted count fits the backend; the exact byte
            // sum is at most MAX_BYTES. Header, vectors and borrowed input
            // remain fixed and live through every synchronous attempt.
            unsafe {
                <Backend as socket::raw::Source>::sendmsg::<Errno>(
                    stream.socket.as_fd(),
                    &header,
                    libc::MSG_NOSIGNAL,
                )
            }
            .map(|count| count.get() as usize)
        },
    )
}
