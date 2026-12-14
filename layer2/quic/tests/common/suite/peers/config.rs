use crate::common::peer;
use dope_quic::conn::life::options::capacity::Capacity;
use dope_quic::conn::life::options::{self, Options};
use dope_quic::proto::param;
use peer::{Config, Setup};
use rustls::{pki_types::UnixTime, time_provider::TimeProvider};

#[derive(Debug)]
pub struct FixedTime(pub Option<UnixTime>);

impl TimeProvider for FixedTime {
    fn current_time(&self) -> Option<UnixTime> {
        self.0
    }
}

pub(crate) fn bounds() -> Result<Options, Setup> {
    let params = param::Set::builder()
        .idle_ms(30_000)
        .initial_data(1 << 24)
        .local_bidi(1 << 16)
        .remote_bidi(1 << 16)
        .bidi_count(512)
        .try_build()
        .map_err(Setup::Params)?;
    Options::try_from(params).map_err(Setup::Options)
}

pub(crate) fn dgram<const MTU: u64>() -> Result<Options, Setup> {
    let params = param::Set::builder()
        .idle_ms(30_000)
        .datagram(Some(65535))
        .try_build()
        .map_err(Setup::Params)?;
    let mut draft: options::Config = Default::default();
    draft.path.params = params;
    draft.path.max_pmtu = MTU;
    Options::try_from(draft).map_err(Setup::Options)
}

fn draft(bytes: u64, bidi: u64, uni: u64) -> Result<options::Config, Setup> {
    let mut draft = options::Config::default();
    draft.path.params = param::Set::builder()
        .idle_ms(30_000)
        .initial_data(1 << 20)
        .local_bidi(1 << 20)
        .remote_bidi(1 << 20)
        .stream_uni(bytes)
        .bidi_count(bidi)
        .uni_count(uni)
        .try_build()
        .map_err(Setup::Params)?;
    Ok(draft)
}

pub(crate) fn steady() -> Result<Options, Setup> {
    Options::try_from(draft(1 << 20, 8, 8)?).map_err(Setup::Options)
}

pub(crate) fn uni(bytes: u64, count: u64) -> Result<Options, Setup> {
    let mut draft = draft(bytes, 0, count)?;
    draft.streams.local_bidi = 0;
    draft.streams.local_uni = 2;
    Options::try_from(draft).map_err(Setup::Options)
}

pub(crate) fn credit() -> Result<Options, Setup> {
    let mut draft = draft(1 << 20, 8, 8)?;
    draft.streams.max_send_bytes = 1;
    draft.streams.max_send_resident = 64;
    draft.streams.send_segments = 4;
    Options::try_from(draft).map_err(Setup::Options)
}

pub(crate) fn journal() -> Result<Options, Setup> {
    let mut options = Config::default().try_build()?;
    options.journals.packet = Capacity::constant::<2>();
    Ok(options)
}
