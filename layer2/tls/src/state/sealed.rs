use std::io::{self, BufRead as _, Read as _};

use dope::core::driver::route;
use o3::{buffer, mem::slot};

use crate::{
    Pooled, error, staging,
    state::{buffers, staged},
    tls::{conn::Connection, roles},
};

/// One exclusive input projection whose authenticated prefix cannot exceed
/// the ciphertext already consumed from that same projection.
struct Input<'a> {
    bytes: &'a mut [u8],
    used: usize,
    len: usize,
}

type Control<'a> = Result<slot::raw::Vacant<'a, error::Error>, slot::Occupied<'a, error::Error>>;

/// Publishes the authenticated prefix in its original input or pool owner.
pub(crate) fn read<'out, 'd, B, R: roles::Protocol + 'd, ID: route::Identity + 'd>(
    state: &mut Connection<'d, R, ID>,
    bytes: &mut B,
    recv: buffers::Reserve<'d>,
    error: slot::raw::Vacant<'out, error::Error>,
) -> (Option<Pooled<'d>>, Control<'out>)
where
    B: buffer::raw::Mutable + buffer::raw::Store,
{
    let mut input = Input {
        bytes: bytes.as_mut(),
        used: 0,
        len: 0,
    };
    let mut staged = staged::Staged::Ready(recv);
    let result = loop {
        if state.peer_closed || state.failed {
            break Ok(error);
        }
        let mut tail = match input.bytes.get(input.used..) {
            Some(tail) if !tail.is_empty() => tail,
            _ => break Ok(error),
        };
        if let Err(cause) = state.native.read_tls(&mut tail) {
            break Err(error.insert(error::Error::Io(cause)));
        }
        let used = input.bytes.len() - tail.len();
        if used == input.used {
            break Ok(error);
        }
        input.used = used;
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
    let len = input.len;
    // SAFETY: Mutable lent the owner's exact stable extent. Only authenticated
    // writes advance len, each within the consumed ciphertext of that same loan.
    B::restrict(unsafe { buffer::raw::Input::from_parts(bytes, 0..len) });
    (chunk, result)
}

fn process<'d, R: roles::Protocol + 'd, ID: route::Identity + 'd>(
    input: &mut Input<'_>,
    state: &mut Connection<'d, R, ID>,
    staged: &mut staged::Staged<'d>,
) -> Result<(), error::Error> {
    let control = match state.native.process_new_packets() {
        Ok(output) => {
            state.peer_closed |= output.peer_has_closed();
            let control = if state.can_write() && output.tls_bytes_to_write() == 0 {
                state.update_keys()
            } else {
                Ok(())
            };
            let count = output.plaintext_bytes_to_read();
            if count <= input.used - input.len {
                let end = input.len + count;
                // SAFETY: end <= used, within this exclusive input. Updating
                // outbound keys leaves the reported plaintext queue unchanged.
                let target = unsafe { input.bytes.get_unchecked_mut(input.len..end) };
                let copied = state
                    .native
                    .reader()
                    .read_exact(target)
                    .map(|()| input.len = end);
                return control.and(copied.map_err(error::Error::Io));
            }
            control
        }
        Err(cause) => Err(cause.into()),
    };
    control.and(copy_plain(input, state, staged))
}

/// Promotes the first complete record when it contains earlier input.
/// Pool admission precedes compaction, preserving bytes on rejection.
fn copy_plain<'d, R: roles::Protocol + 'd, ID: route::Identity + 'd>(
    input: &mut Input<'_>,
    state: &mut Connection<'d, R, ID>,
    staged: &mut staged::Staged<'d>,
) -> Result<(), error::Error> {
    loop {
        let mut reader = state.native.reader();
        let plain = match reader.fill_buf() {
            Ok([]) => return Ok(()),
            Ok(plain) => plain,
            Err(cause) if cause.kind() == io::ErrorKind::WouldBlock => return Ok(()),
            Err(cause) => return Err(error::Error::Io(cause)),
        };
        let len = plain.len();
        if len > input.used - input.len {
            if input.len == 0 {
                staged.copy(plain)?;
                reader.consume(len);
                continue;
            }
            // SAFETY: only admitted writes increase len; the original
            // exclusive projection retains that authenticated prefix.
            let prior = unsafe { input.bytes.get_unchecked_mut(..input.len) };
            let prefix = prior.len().min(staging::MAX_PLAINTEXT);
            staged.copy(&prior[..prefix])?;
            prior.copy_within(prefix.., 0);
            input.len -= prefix;
            if len > input.used - input.len {
                return Err(error::Error::InvalidBufferProgress);
            }
        }
        let end = input.len + len;
        // SAFETY: admission above proves end <= used <= this unchanged
        // input's extent. This exact target has the plaintext's length.
        let target = unsafe { input.bytes.get_unchecked_mut(input.len..end) };
        target.copy_from_slice(plain);
        input.len = end;
        reader.consume(len);
    }
}
const _: () = assert!(size_of::<Input<'static>>() == 4 * size_of::<usize>());
