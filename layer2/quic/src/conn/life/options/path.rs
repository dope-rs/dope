use crate::conn;
use crate::conn::life::options::{Field, Invalid};
use crate::proto::{datagram, param, recovery::pmtud};
use crate::wire::varint;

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

#[derive(Clone, Copy)]
pub(in crate::conn) struct Flow<'a>(&'a Transport);

#[derive(Clone, Copy)]
pub(in crate::conn) struct Identity<'a>(&'a Transport);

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

    pub(in crate::conn) const fn flow(&self) -> Flow<'_> {
        Flow(self)
    }

    pub(in crate::conn) const fn identity(&self) -> Identity<'_> {
        Identity(self)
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

impl Flow<'_> {
    pub(in crate::conn) const fn initial_data(self) -> varint::VarInt {
        self.0.params.flow().initial_data()
    }

    pub(in crate::conn) const fn local_bidi(self) -> varint::VarInt {
        self.0.params.flow().local_bidi()
    }

    pub(in crate::conn) const fn remote_bidi(self) -> varint::VarInt {
        self.0.params.flow().remote_bidi()
    }

    pub(in crate::conn) const fn stream_uni(self) -> varint::VarInt {
        self.0.params.flow().stream_uni()
    }

    pub(in crate::conn) const fn datagram(self) -> Option<u64> {
        self.0.params.flow().datagram()
    }
}

impl Identity<'_> {
    pub(in crate::conn) const fn is_fixed(self) -> bool {
        self.0.params.identity().is_fixed()
    }

    pub(in crate::conn) const fn cid_limit(self) -> u64 {
        self.0.params.identity().cid_limit()
    }
}

impl Default for Path {
    fn default() -> Self {
        Self::DEFAULT
    }
}

const _: () = {
    assert!(std::mem::size_of::<Transport>() == std::mem::size_of::<Path>());
    assert!(std::mem::size_of::<Flow<'static>>() == std::mem::size_of::<usize>());
    assert!(std::mem::size_of::<Identity<'static>>() == std::mem::size_of::<usize>());
};
