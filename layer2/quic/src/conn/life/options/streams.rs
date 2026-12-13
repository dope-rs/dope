use o3::depot::capacity;
use std::num;

use crate::conn;
use crate::conn::life::options::{Field, Invalid};
use crate::wire::ranges;
use conn::stream;

type Events = capacity::Limit<{ conn::MAX_QUEUE_CAPACITY }>;

pub struct Streams {
    pub events: usize,
    pub receive_segments: usize,
    pub max_send_bytes: usize,
    pub max_send_resident: usize,
    pub send_segments: usize,
    pub local_bidi: usize,
    pub local_uni: usize,
}

#[derive(Clone, Copy)]
pub(in crate::conn) struct Limits {
    events: Events,
    receive_segments: Parts,
    max_send_bytes: num::NonZero<usize>,
    max_send_resident: num::NonZero<usize>,
    send_segments: Parts,
    local: [conn::StreamCount; 2],
    peer: [conn::StreamCount; 2],
    capacities: stream::Capacities,
}

#[derive(Clone, Copy)]
#[repr(transparent)]
pub(in crate::conn) struct Parts(num::NonZero<usize>);

impl Streams {
    pub(super) const DEFAULT: Self = Self {
        events: Events::fixed::<1024>().get(),
        receive_segments: ranges::MAX,
        max_send_bytes: 64 * 1024 * 1024,
        max_send_resident: 64 * 1024 * 1024,
        send_segments: 4096,
        local_bidi: 1024,
        local_uni: 1024,
    };

    pub(super) const fn try_prove(self, peer: [conn::StreamCount; 2]) -> Result<Limits, Invalid> {
        let Some(events) = Events::new(self.events) else {
            return Err(Invalid::new(
                Field::StreamEvents,
                self.events as u64,
                1,
                conn::MAX_QUEUE_CAPACITY as u64,
            ));
        };
        let Some(recv) = Parts::new(self.receive_segments) else {
            return Err(Invalid::new(
                Field::ReceiveSegments,
                self.receive_segments as u64,
                1,
                conn::MAX_QUEUE_CAPACITY as u64,
            ));
        };
        let Some(bytes) = num::NonZero::new(self.max_send_bytes) else {
            return Err(Invalid::new(Field::SendBytes, 0, 1, usize::MAX as u64));
        };
        let Some(resident) = num::NonZero::new(self.max_send_resident) else {
            return Err(Invalid::new(Field::SendResident, 0, 1, usize::MAX as u64));
        };
        let Some(send) = Parts::new(self.send_segments) else {
            return Err(Invalid::new(
                Field::SendSegments,
                self.send_segments as u64,
                1,
                conn::MAX_QUEUE_CAPACITY as u64,
            ));
        };
        let Some(bidi) = conn::StreamCount::from_usize(self.local_bidi) else {
            return Err(Invalid::new(
                Field::LocalBidi,
                self.local_bidi as u64,
                0,
                conn::MAX_STREAMS,
            ));
        };
        let Some(uni) = conn::StreamCount::from_usize(self.local_uni) else {
            return Err(Invalid::new(
                Field::LocalUni,
                self.local_uni as u64,
                0,
                conn::MAX_STREAMS,
            ));
        };
        let local = [bidi, uni];
        Ok(Limits {
            events,
            receive_segments: recv,
            max_send_bytes: bytes,
            max_send_resident: resident,
            send_segments: send,
            local,
            peer,
            capacities: stream::Capacities::new(local, peer),
        })
    }
}

impl Parts {
    pub(in crate::conn) const fn nonzero(self) -> num::NonZero<usize> {
        self.0
    }

    const fn new(value: usize) -> Option<Self> {
        match num::NonZero::new(value) {
            Some(value) if value.get() <= conn::MAX_QUEUE_CAPACITY => Some(Self(value)),
            _ => None,
        }
    }

    pub(in crate::conn) const fn get(self) -> usize {
        self.0.get()
    }
}

impl Limits {
    pub(in crate::conn) const fn events(&self) -> Events {
        self.events
    }

    pub(in crate::conn) const fn capacities(&self) -> stream::Capacities {
        self.capacities
    }

    pub(in crate::conn) const fn recv_parts(&self) -> Parts {
        self.receive_segments
    }

    pub(in crate::conn) const fn send_bytes(&self) -> num::NonZero<usize> {
        self.max_send_bytes
    }

    pub(in crate::conn) const fn resident(&self) -> num::NonZero<usize> {
        self.max_send_resident
    }

    pub(in crate::conn) const fn send_parts(&self) -> Parts {
        self.send_segments
    }

    pub(in crate::conn) const fn local(&self) -> [conn::StreamCount; 2] {
        self.local
    }

    pub(in crate::conn) const fn peer(&self) -> [conn::StreamCount; 2] {
        self.peer
    }

    pub(super) const fn into_draft(self) -> Streams {
        Streams {
            events: self.events.get(),
            receive_segments: self.receive_segments.0.get(),
            max_send_bytes: self.max_send_bytes.get(),
            max_send_resident: self.max_send_resident.get(),
            send_segments: self.send_segments.0.get(),
            local_bidi: self.local[0].into_usize(),
            local_uni: self.local[1].into_usize(),
        }
    }
}

impl Default for Streams {
    fn default() -> Self {
        Self::DEFAULT
    }
}

const _: () = {
    assert!(std::mem::size_of::<Parts>() == std::mem::size_of::<usize>());
    assert!(std::mem::size_of::<Option<Parts>>() == std::mem::size_of::<Parts>());
    assert!(
        std::mem::size_of::<Limits>()
            <= std::mem::size_of::<Streams>()
                + std::mem::size_of::<Events>()
                + std::mem::size_of::<[conn::StreamCount; 2]>()
                + std::mem::size_of::<stream::Capacities>()
    );
};
