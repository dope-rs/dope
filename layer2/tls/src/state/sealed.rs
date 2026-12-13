use std::io::{self, BufRead as _};

use dope::core::driver::route;
use o3::{
    buffer::{self, write::consume::Rewrite},
    mem::slot,
};

use crate::{
    Pooled, error, staging,
    state::{buffers, staged},
    tls::{conn::Connection, roles},
};

type Control<'a> = Result<slot::Vacant<'a, error::Error>, slot::Occupied<'a, error::Error>>;

/// Publishes the authenticated prefix in its original input or pool owner.
pub(crate) fn read<'out, 'd, B, R: roles::Protocol + 'd, ID: route::Identity + 'd>(
    state: &mut Connection<'d, R, ID>,
    bytes: &mut B,
    recv: buffers::Reserve<'d>,
    error: slot::Vacant<'out, error::Error>,
) -> (Option<Pooled<'d>>, Control<'out>)
where
    B: buffer::raw::Mutable + buffer::raw::Store,
{
    let mut input = Rewrite::new(bytes);
    let mut staged = staged::Staged::Ready(recv);
    let result = loop {
        if state.peer_closed || state.failed || !input.has_input() {
            break Ok(error);
        }
        match state.native.read_tls(&mut input) {
            Ok(0) => break Ok(error),
            Ok(_) => {}
            Err(cause) => break Err(error.insert(error::Error::Io(cause))),
        }
        if let Err(cause) = process(&mut input, state, &mut staged) {
            break Err(error.insert(cause));
        }
    };
    state.failed |= result.is_err();
    let chunk = match staged {
        staged::Staged::Ready(recv) => {
            drop(recv);
            None
        }
        staged::Staged::Retained(chunk) => Some(chunk),
        staged::Staged::Released => None,
    };
    input.commit();
    (chunk, result)
}

fn process<'d, R: roles::Protocol + 'd, ID: route::Identity + 'd>(
    input: &mut Rewrite<'_, impl buffer::raw::Mutable + buffer::raw::Store>,
    state: &mut Connection<'d, R, ID>,
    staged: &mut staged::Staged<'d>,
) -> Result<(), error::Error> {
    let (control, reader) = match state.native.process_new_packets() {
        Ok(output) => {
            state.peer_closed |= output.peer_has_closed();
            let control = if state.can_write() && output.tls_bytes_to_write() == 0 {
                state.update_keys()
            } else {
                Ok(())
            };
            let count = output.plaintext_bytes_to_read();
            let mut reader = state.native.reader();
            if let Some(copied) = input.try_fill(count, &mut reader) {
                return control.and(copied.map_err(error::Error::Io));
            }
            (control, reader)
        }
        Err(cause) => (Err(cause.into()), state.native.reader()),
    };
    control.and(copy_plain(input, reader, staged))
}

/// Promotes the first complete record when it contains earlier input.
/// Pool admission precedes compaction, preserving bytes on rejection.
fn copy_plain<'d>(
    input: &mut Rewrite<'_, impl buffer::raw::Mutable + buffer::raw::Store>,
    mut reader: rustls::Reader<'_>,
    staged: &mut staged::Staged<'d>,
) -> Result<(), error::Error> {
    loop {
        let plain = match reader.fill_buf() {
            Ok([]) => return Ok(()),
            Ok(plain) => plain,
            Err(cause) if cause.kind() == io::ErrorKind::WouldBlock => return Ok(()),
            Err(cause) => return Err(error::Error::Io(cause)),
        };
        let len = plain.len();
        if input.try_append(plain).is_err() {
            if let Some(prior) = input.prefix(staging::MAX_PLAINTEXT) {
                staged.copy(prior.as_ref())?;
                Rewrite::discard(prior);
                if input.try_append(plain).is_err() {
                    return Err(error::Error::InvalidBufferProgress);
                }
            } else {
                staged.copy(plain)?;
            }
        }
        reader.consume(len);
    }
}
