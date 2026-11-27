use o3::buffer::write;

use crate::{
    conn::output::transmit::{self, builder, packet::plan::Body},
    stream,
};
use builder::app::probe;

pub(in crate::conn::output::transmit) fn write<
    'd,
    const PTO: bool,
    const DOMAIN: u8,
    B: stream::Recv,
>(
    build: &mut builder::Builder<'_, 'd, DOMAIN, B>,
    frames: &mut write::Append<'_>,
    limit: usize,
    commit: &mut Body,
) -> Result<bool, transmit::Admission> {
    commit.flags.set_early(true);
    if PTO {
        if !probe::early(build, frames, limit, commit)? {
            return Ok(false);
        }
    } else {
        unsafe { build.write_streams::<true, _>(frames, limit, commit) }?;
    }
    if frames.is_empty() {
        return Ok(false);
    }
    commit.flags.set_flight(true);
    Ok(true)
}
