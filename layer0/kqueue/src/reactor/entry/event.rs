use o3::{base::num::bounded, buffer::bytes::bounded::MAX};
use std::os::fd;

use dope_sys::{
    Errno,
    io::{
        reactor::{
            complete, read,
            ready::delivery::entry,
            retry::{self, Context as _},
        },
        socket::{self, accept},
    },
};

use crate::{
    Unsupported,
    reactor::entry::{Accepted, Bytes, Flow, Key, Unit},
};

#[repr(transparent)]
pub struct Event<C: entry::Context, B>(pub Option<Keyed<C, B>>);

pub struct Keyed<C: entry::Context, B> {
    pub ud: Key<C>,
    pub state: Native<C, B>,
}

impl<C: entry::Context, B> Event<C, B> {
    pub const SHUTDOWN: Self = Self(None);

    fn new(ud: Key<C>, state: Native<C, B>) -> Self {
        Self(Some(Keyed { ud, state }))
    }
}

pub enum Native<C: entry::Context, B> {
    AcceptSuccess {
        accepted: Accepted<C>,
        flow: Flow<C>,
    },
    AcceptFailure {
        failure: C::Failure,
        flow: Flow<C>,
    },
    RecvData {
        flow: Flow<C>,
        buffer: B,
    },
    RecvControl {
        result: Unit<C>,
        flow: Flow<C>,
    },
    Send {
        result: Bytes<C>,
    },
    Connect {
        result: Unit<C>,
    },
    Create {
        slot: C::Outbound,
        result: Result<C::Handle, socket::Create>,
    },
    Open {
        result: Result<fd::OwnedFd, Errno>,
    },
    Write {
        result: Bytes<C>,
    },
    Read {
        result: Bytes<C>,
    },
    Sync {
        result: Unit<C>,
    },
}

impl<C: entry::Context, B> complete::Event for Event<C, B> {
    type Key = Key<C>;

    fn token(&self) -> Option<Self::Key> {
        self.0.as_ref().map(|entry| entry.ud)
    }
    fn is_terminal(&self) -> bool {
        self.0.as_ref().is_some_and(|entry| match &entry.state {
            Native::AcceptSuccess { flow, .. }
            | Native::AcceptFailure { flow, .. }
            | Native::RecvData { flow, .. }
            | Native::RecvControl { flow, .. } => *flow == C::LAST,
            Native::Send { .. }
            | Native::Connect { .. }
            | Native::Create { .. }
            | Native::Open { .. }
            | Native::Write { .. }
            | Native::Read { .. }
            | Native::Sync { .. } => true,
        })
    }
}

impl<C: entry::Context, B> read::Complete for Event<C, B> {
    type Accepted = Accepted<C>;
    type Buffer = Unsupported;
    type Flow = Flow<C>;

    const LAST: Self::Flow = C::LAST;
    const MORE: Self::Flow = C::MORE;

    fn accepted(ud: Key<C>, accepted: Self::Accepted, flow: Flow<C>) -> Self {
        Self::new(ud, Native::AcceptSuccess { accepted, flow })
    }

    fn rejected(ud: Key<C>, cause: accept::Error, flow: Flow<C>) -> Self {
        Self::new(
            ud,
            Native::AcceptFailure {
                failure: cause.into(),
                flow,
            },
        )
    }

    fn received(_: Key<C>, buffer: Unsupported, _: Flow<C>) -> Self {
        match buffer {}
    }

    fn control(ud: Key<C>, result: Result<(), Errno>, flow: Flow<C>) -> Self {
        Self::new(
            ud,
            Native::RecvControl {
                result: C::Writer::connected(result),
                flow,
            },
        )
    }
}

impl<C: entry::Context, B> retry::Complete<C::Writer> for Event<C, B> {
    fn sent(ud: Key<C>, result: Bytes<C>) -> Self {
        Self::new(ud, Native::Send { result })
    }

    fn connected(ud: Key<C>, result: Unit<C>) -> Self {
        Self::new(ud, Native::Connect { result })
    }
}

impl<C: entry::Context, B> entry::Create<C::Outbound, C::Handle> for Event<C, B> {
    fn created(ud: Key<C>, slot: C::Outbound, result: Result<C::Handle, socket::Create>) -> Self {
        Self::new(ud, Native::Create { slot, result })
    }
}

impl<C: entry::Context, B> Event<C, B> {
    pub(crate) fn selected(ud: Key<C>, buffer: B, flow: Flow<C>) -> Self {
        Self::new(ud, Native::RecvData { flow, buffer })
    }

    pub(crate) fn opened(ud: Key<C>, result: Result<fd::OwnedFd, Errno>) -> Self {
        Self::new(ud, Native::Open { result })
    }

    pub(crate) fn write(
        ud: Key<C>,
        result: Result<bounded::raw::U32<0, { MAX as u32 }>, Errno>,
    ) -> Self {
        Self::new(
            ud,
            Native::Write {
                result: C::Writer::sent(result.map(Into::into)),
            },
        )
    }

    pub(crate) fn read(
        ud: Key<C>,
        result: Result<bounded::raw::U32<0, { MAX as u32 }>, Errno>,
    ) -> Self {
        Self::new(
            ud,
            Native::Read {
                result: C::Writer::sent(result.map(Into::into)),
            },
        )
    }

    pub(crate) fn sync(ud: Key<C>, result: Result<(), Errno>) -> Self {
        Self::new(
            ud,
            Native::Sync {
                result: C::Writer::connected(result),
            },
        )
    }
}
