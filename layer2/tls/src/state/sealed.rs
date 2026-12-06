use std::io::{self, BufRead as _};

use dope::core::driver::route;
use o3::buffer;

use crate::{
    error, staging,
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

/// Publishes the authenticated prefix in its original input or pool owner.
pub(crate) fn read<'d, B, R: roles::Protocol + 'd, ID: route::Identity + 'd>(
    state: &mut Connection<'d, R, ID>,
    mut bytes: B,
    recv: buffers::Reserve<'d>,
) -> (staged::Output<'d>, B)
where
    B: buffer::raw::Mutable + buffer::raw::Store,
{
    let mut input = Input {
        bytes: bytes.as_mut(),
        used: 0,
        len: 0,
    };
    let mut staged = staged::Staged::Ready(recv);
    let mut result = Ok(());
    while input.used != input.bytes.len() && !state.peer_closed && !state.failed {
        // SAFETY: used starts at zero. Rustls read_tls returns this exact
        // slice reader's count unchanged, bounded by the unread suffix;
        // no operation changes this private input projection.
        let mut tail = unsafe { input.bytes.get_unchecked(input.used..) };
        let count = match state.native.read_tls(&mut tail) {
            Ok(count) => count,
            Err(cause) => {
                result = Err(error::Error::Io(cause));
                break;
            }
        };
        input.used += count;
        if count == 0 {
            break;
        }
        result = process(state).and(copy_plain(&mut input, state, &mut staged));
        if result.is_err() {
            break;
        }
    }
    state.failed |= result.is_err();
    let chunk = match staged {
        staged::Staged::Ready(recv) => {
            drop(recv);
            None
        }
        staged::Staged::Retained(chunk) => Some(chunk),
        staged::Staged::Released => None,
    };
    let output = staged::Output {
        chunk,
        control: result,
    };
    let len = input.len;
    // SAFETY: Mutable lent the owner's exact stable extent. Only authenticated
    // writes advance len, each within the consumed ciphertext of that same loan.
    B::restrict(unsafe { buffer::raw::Input::from_parts(&mut bytes, 0..len) });
    (output, bytes)
}

fn process<'d, R: roles::Protocol + 'd, ID: route::Identity + 'd>(
    state: &mut Connection<'d, R, ID>,
) -> Result<(), error::Error> {
    let output = state.native.process_new_packets()?;
    state.peer_closed |= output.peer_has_closed();
    state.update()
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
