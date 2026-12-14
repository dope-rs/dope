use crate::conn;
use crate::conn::life::options::{Field, Invalid};
use crate::proto::{datagram, param, recovery::pmtud};

type Maximum = datagram::Size<{ pmtud::MAX_PMTU }>;

pub struct Path {
    pub params: param::Set,
    pub max_pmtu: u64,
}

#[derive(Clone)]
pub(in crate::conn) struct Transport {
    params: param::Set,
    max_pmtu: Maximum,
}

impl Path {
    pub const CID_LIMIT: u64 = conn::MAX_ACTIVE_CONNECTION_IDS as u64;

    pub(super) const DEFAULT: Self = Self {
        params: param::Set::DEFAULT,
        max_pmtu: pmtud::DEFAULT_MAX_PMTU,
    };

    pub(super) const fn try_prove(self) -> Result<(Transport, [conn::StreamCount; 2]), Invalid> {
        let Some(max_pmtu) = Maximum::new(self.max_pmtu) else {
            return Err(Invalid::new(
                Field::Pmtu,
                self.max_pmtu,
                pmtud::BASE_PMTU,
                pmtud::MAX_PMTU,
            ));
        };
        let peer = match self.try_flow() {
            Ok(peer) => peer,
            Err(error) => return Err(error),
        };
        let actual = self.params.identity().cid_limit();
        if actual > Self::CID_LIMIT {
            return Err(Invalid::new(
                Field::ConnectionIds,
                actual,
                2,
                Self::CID_LIMIT,
            ));
        }
        Ok((
            Transport {
                params: self.params,
                max_pmtu,
            },
            peer,
        ))
    }

    const fn try_flow(&self) -> Result<[conn::StreamCount; 2], Invalid> {
        let flow = self.params.flow();
        let credit = conn::MAX_FLOW_CONTROL_CREDIT;
        let actual = flow.initial_data().get();
        if actual > credit {
            return Err(Invalid::new(Field::InitialData, actual, 0, credit));
        }
        let actual = flow.local_bidi().get();
        if actual > credit {
            return Err(Invalid::new(Field::LocalBidiData, actual, 0, credit));
        }
        let actual = flow.remote_bidi().get();
        if actual > credit {
            return Err(Invalid::new(Field::RemoteBidiData, actual, 0, credit));
        }
        let actual = flow.stream_uni().get();
        if actual > credit {
            return Err(Invalid::new(Field::StreamUniData, actual, 0, credit));
        }
        let actual = flow.bidi_count();
        let Some(bidi) = conn::StreamCount::from_usize(actual as usize) else {
            return Err(Invalid::new(Field::PeerBidi, actual, 0, conn::MAX_STREAMS));
        };
        let actual = flow.uni_count();
        let Some(uni) = conn::StreamCount::from_usize(actual as usize) else {
            return Err(Invalid::new(Field::PeerUni, actual, 0, conn::MAX_STREAMS));
        };
        Ok([bidi, uni])
    }
}

impl Transport {
    pub(in crate::conn) const fn params(&self) -> &param::Set {
        &self.params
    }

    pub(in crate::conn) const fn max_pmtu(&self) -> Maximum {
        self.max_pmtu
    }

    pub(in crate::conn) fn cap_udp(&mut self, cap: datagram::Size) {
        self.max_pmtu = self.max_pmtu.cap(cap);
        self.params.cap_udp(cap);
    }

    pub(super) fn into_draft(self) -> Path {
        Path {
            params: self.params,
            max_pmtu: self.max_pmtu.get().into(),
        }
    }
}

impl Default for Path {
    fn default() -> Self {
        Self::DEFAULT
    }
}

const _: () = assert!(std::mem::size_of::<Transport>() == std::mem::size_of::<Path>());
