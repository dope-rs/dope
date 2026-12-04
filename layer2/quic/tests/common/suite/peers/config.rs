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

/// Transport configurations used by packet recovery and allocation fixtures.
pub trait Parameters: Sized {
    fn try_bounds() -> Result<Self, Setup>;
    fn try_datagram<const MTU: u64>() -> Result<Self, Setup>;
    fn try_steady() -> Result<Self, Setup>;
    fn try_send() -> Result<Self, Setup>;
    fn try_recv() -> Result<Self, Setup>;
    fn try_credit() -> Result<Self, Setup>;
    fn try_journal() -> Result<Self, Setup>;
}

impl Parameters for Options {
    fn try_bounds() -> Result<Self, Setup> {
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

    fn try_datagram<const MTU: u64>() -> Result<Self, Setup> {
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

    fn try_steady() -> Result<Self, Setup> {
        let params = param::Set::builder()
            .idle_ms(30_000)
            .initial_data(1 << 20)
            .local_bidi(1 << 20)
            .remote_bidi(1 << 20)
            .stream_uni(1 << 20)
            .bidi_count(8)
            .uni_count(8)
            .try_build()
            .map_err(Setup::Params)?;
        Options::try_from(params).map_err(Setup::Options)
    }

    fn try_send() -> Result<Self, Setup> {
        let options = Self::try_steady()?;
        let params = options
            .params()
            .to_builder()
            .bidi_count(0)
            .uni_count(8)
            .try_build()
            .map_err(Setup::Params)?;
        let mut draft: options::Config = options.into();
        draft.path.params = params;
        draft.streams.local_bidi = 0;
        draft.streams.local_uni = 2;
        Options::try_from(draft).map_err(Setup::Options)
    }

    fn try_recv() -> Result<Self, Setup> {
        let options = Self::try_steady()?;
        let params = options
            .params()
            .to_builder()
            .stream_uni(64)
            .bidi_count(0)
            .uni_count(2)
            .try_build()
            .map_err(Setup::Params)?;
        let mut draft: options::Config = options.into();
        draft.path.params = params;
        draft.streams.local_bidi = 0;
        draft.streams.local_uni = 2;
        Options::try_from(draft).map_err(Setup::Options)
    }

    fn try_credit() -> Result<Self, Setup> {
        let mut draft: options::Config = Self::try_steady()?.into();
        draft.streams.max_send_bytes = 1;
        draft.streams.max_send_resident = 64;
        draft.streams.send_segments = 4;
        Options::try_from(draft).map_err(Setup::Options)
    }

    fn try_journal() -> Result<Self, Setup> {
        let mut options = Config::default().try_build()?;
        options.journals.packet = Capacity::constant::<2>();
        Ok(options)
    }
}
