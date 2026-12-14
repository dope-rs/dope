use std::{mem, num};

use dope_sys::{
    engine::{self, Port as _, Queue as _, Rejected, admit, register, ring::config::Build},
    io::{
        reactor::{event::kind, submit::Slot},
        socket::{self, addr, option::Cursor},
    },
    ring::cqe::flags::Buffer,
    table::permit::Create as _,
};
use o3::{
    buffer::storage::provided::native,
    depot::{self, capacity::Limit},
    mem::slot,
};

use crate::{
    Backend, Permits, Pool, Released, Resources, Token,
    driver::{
        Local,
        life::domain::{Access, sealed::Registered},
        result::Refused,
        retained::{
            self,
            flight::{self, Echo, Flight},
        },
        route::{self, indices::SlotIndex},
        settings,
    },
    executor,
    io::{
        fd::handles::{Descriptor, PhysicalSlot},
        socket::{
            option::{self, MAX_STREAM_OPTIONS, Tuning},
            pending::{Cause, Owner, Rejection},
        },
    },
    ring::{Engine, Grant, Host, Pending, Table, Tune},
};

type Opened<'p, Q> = (
    native::raw::Retained<Engine, Pool>,
    Permits,
    slot::Vacant<'p, Q>,
);

pub(crate) fn try_new<'p, Q>(
    plan: &settings::Plan<'_>,
    recovery: &'p mut engine::Recovery<Resources, Released, Q>,
    access: Access,
) -> Result<Opened<'p, Q>, executor::Error<'p>> {
    let config = plan.config();
    let queues = config.queue_layout();
    let slots = config.file_slots();
    let files = slots.bound();
    let count = plan.receivers();
    let receive = Permits::try_new(count as usize).map_err(Refused::from)?;
    let tuning = Table::try_new(files.nonzero()).map_err(Refused::from)?;
    let input = Build {
        submit: num::NonZero::<u32>::MIN.saturating_add(queues.submission().get() - 1),
        complete: num::NonZero::<u32>::MIN.saturating_add(queues.completion().get() - 1),
        defer: matches!(config.progress(), settings::Progress::BatchedWhenSupported),
        files: files.into_u32(),
        range: slots.accept_slot().map(SlotIndex::position),
        receive: config.receive().native(),
    };
    let opened = <Backend as engine::Native>::try_new::<Token, Q>(input, recovery).map_err(
        |why| match why {
            Rejected::Refused(cause) => Refused::Native(cause).into(),
            Rejected::Removed(pair) => Refused::Removal(pair).into(),
            Rejected::Cleanup(state) => executor::Error::Cleanup(state),
            Rejected::Release(state) => executor::Error::Release(state),
        },
    )?;
    let boot = unsafe { depot::raw::Proof::initialized((opened, Host(()))) };
    let ((ring, pool, ready), auth) = admit::Authority::install(boot);
    let engine = Engine {
        ring,
        tuning,
        authority: auth,
        retired: None,
    };
    Ok((
        native::raw::Retained::new(engine, pool, access),
        receive,
        ready,
    ))
}

pub(crate) fn register(
    backend: &mut Engine,
    source: Registered<'_>,
) -> Result<(), register::Error<crate::Reject>> {
    let vacancy = backend.ring.submission().try_one()?;
    let grant = Grant(vacancy, Token::shutdown(), source.into_source());
    admit::Service::arm(backend.authority.issue(grant)).map_err(register::Error::Register)
}

pub(crate) fn release<'d>(local: &mut Local<'d>, token: Pending<'d>) {
    local.backend.release(token);
}

const _: () = {
    assert!(usize::BITS >= u32::BITS);
    assert!(mem::size_of::<(Buffer, settings::Buffers)>() == mem::size_of::<u32>());
    assert!(mem::align_of::<(Buffer, settings::Buffers)>() == mem::align_of::<u16>());
};

type Input<'s, 'd, T, C> = (&'s flight::raw::Slots<'d, T>, route::Operation<'d, T, C>);
type Connect<'s, 'd, 'a, T> =
    retained::Granted<Input<'s, 'd, T, kind::Connect>, PhysicalSlot, addr::Addr<'a>>;
type Options<O> = (Limit<MAX_STREAM_OPTIONS>, O);

fn submit<'d, T, C>(
    driver: &mut Local<'d>,
    (slots, op): Input<'_, 'd, T, C>,
    slot: PhysicalSlot,
    (count, options): Options<impl Cursor>,
    terminal: Option<addr::Addr<'_>>,
) -> Result<Flight<'d, C>, Cause>
where
    C: kind::Flight,
    T: route::Tag + route::Select<C>,
{
    let backend = &mut *driver.backend;
    let ready = backend
        .ring
        .submission()
        .try_reserve(count)
        .map_err(|error| Cause::Submit(error.retry(&mut driver.retry).into()))?;
    let reserved = slots
        .try_reserve(op, &driver.flights)
        .map_err(Cause::Submit)?;
    let token = Token::tuning(Tune::new(slot.into()));
    let slot = Slot::from_le(slot.into());
    let terminal = terminal
        .map(|address| socket::Deferred::new(backend.authority.issue(Grant((), slot, address))));
    let values = backend
        .tuning
        .begin(slot, Echo::from(&reserved), count.count(), terminal);
    let grant = Grant(ready, token, (values, options, slot));
    admit::Chain::submit(backend.authority.issue(grant));
    Ok(reserved.into())
}

pub(crate) fn connect<'d, T: route::Tag + route::Select<kind::Connect>>(
    driver: &mut Local<'d>,
    grant: Connect<'_, 'd, '_, T>,
    options: Option<Options<impl Cursor>>,
) -> Result<Flight<'d, kind::Connect>, Cause> {
    let (input, slot, address) = grant.into_parts();
    if let Some(options) = options {
        return submit(driver, input, slot, options, Some(address));
    }
    let auth = driver.backend.authority();
    let (permit, reserved) = input.0.admit(driver, input.1).map_err(Cause::Submit)?;
    let slot = Slot::from_le(slot.into());
    let entry = socket::Deferred::new(auth.issue(Grant((), slot, address)));
    let grant = Grant(permit, Token::from(&reserved), entry);
    admit::Service::defer(auth.issue(grant));
    Ok(reserved.into())
}

pub(crate) fn tune<'d, T: route::Tag + route::Select<kind::Tuning>>(
    driver: &mut Local<'d>,
    input: Input<'_, 'd, T, kind::Tuning>,
    fd: Descriptor<'d>,
    options: Option<&option::Plan>,
) -> Result<Tuning<'d>, Rejection<'d>> {
    let Some(options) = options else {
        return Ok(Tuning::Applied(fd));
    };
    match submit(driver, input, fd.slot(), options.cursor(), None) {
        Ok(flight) => Ok(Tuning::Pending(Owner::new(fd, flight))),
        Err(cause) => Err(Rejection::new(fd, cause)),
    }
}
