use std::{mem, num};

use dope_sys::{
    engine::{self, Port as _, Queue as _, Rejected, admit, register, ring::config::Build},
    io::{
        reactor::event::kind,
        request::Source,
        socket::{self, addr, option::Cursor},
    },
    memory::Receive,
    ring::cqe::flags::Buffer,
    table::{
        permit::Create as _,
        token::{Codec, Tuning as _},
    },
};
use o3::depot::{self, capacity::Limit};

use crate::{
    Backend, Permits, Released, Resources, Token,
    driver::{
        Local,
        life::{
            domain::{
                launch::Joined,
                sealed::{Opened, Registered},
            },
            native::Context,
        },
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
            peer::Query,
            pending::{Cause, Rejection},
        },
    },
    ring::{Engine, Grant, Host, Pending, Table},
};

pub(crate) fn try_end(joined: Joined<'_>) -> Result<(), crate::Stopped> {
    let (owner, shared, ended) = joined.into_parts();
    let pool = shared.into_pool();
    let engine = owner.into_inner();
    // SAFETY: the issuer has joined. The two mappings and tuning owner stay
    // together through teardown or transfer to the retained cleanup suffix.
    unsafe {
        <Backend as engine::raw::Native>::try_end(
            engine.ring,
            pool,
            engine.tuning.into_storage(),
            ended,
        )
    }
}

pub(crate) fn try_new<'p, Q>(
    plan: &settings::Plan<'_>,
    recovery: &'p mut engine::raw::Recovery<Resources, Released, Q>,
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
        receivers: count,
        range: slots.accept_slot().map(SlotIndex::position),
        receive: config.receive().native(),
    };
    let boot = unsafe {
        let opened =
            <Backend as engine::raw::Native>::try_new::<Token, Receive, Q>(input, recovery)
                .map_err(|why| match why {
                    Rejected::Refused(cause) => Refused::Native(cause).into(),
                    Rejected::Removed(pair) => Refused::Removal(pair).into(),
                    Rejected::Cleanup(state) => executor::Error::Cleanup(state),
                    Rejected::Release(state) => executor::Error::Release(state),
                })?;
        depot::raw::Proof::initialized(admit::Boot(opened, Host(())))
    };
    let ((ring, pool, ready), auth) = admit::Authority::install(boot);
    let engine = Engine {
        ring,
        tuning,
        authority: auth,
    };
    Ok(Opened::new(engine, pool, receive, ready))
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
    let token = Token::tuning(<Token as Codec>::Tuning::new(SlotIndex::from(slot)));
    let slot = <Backend as Source<Context>>::target(slot);
    let terminal = terminal
        .map(|address| socket::Deferred::new(backend.authority.issue(Grant((), slot, address))));
    let state = backend.tuning.admitted(slot);
    let values = state.begin(Echo::from(&reserved), count.count(), terminal);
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
    let slot = <Backend as Source<Context>>::target(slot);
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
    let fd = (fd, driver.driver.brand);
    let Some(options) = options else {
        return Ok(fd.into());
    };
    match submit(driver, input, fd.0.slot(), options.cursor(), None) {
        Ok(flight) => Ok((fd, flight).into()),
        Err(cause) => Err((fd, cause).into()),
    }
}

pub(crate) fn peer<'d, T: route::Tag + route::Select<kind::Tuning>>(
    driver: &mut Local<'d>,
    (slots, op): Input<'_, 'd, T, kind::Tuning>,
    fd: Descriptor<'d>,
) -> Result<Query<'d>, Rejection<'d>> {
    let fd = (fd, driver.driver.brand);
    let backend = &mut *driver.backend;
    let ready = match backend.ring.submission().try_one() {
        Ok(ready) => ready,
        Err(full) => return Err((fd, Cause::Submit(full.retry(&mut driver.retry).into())).into()),
    };
    let reserved = match slots.try_reserve(op, &driver.flights) {
        Ok(reserved) => reserved,
        Err(cause) => return Err((fd, Cause::Submit(cause)).into()),
    };
    let slot = fd.0.slot();
    let token = Token::tuning(<Token as Codec>::Tuning::new(SlotIndex::from(slot)));
    let slot = <Backend as Source<Context>>::target(slot);
    let state = backend.tuning.admitted(slot);
    let output = state.peer(Echo::from(&reserved));
    let grant = Grant(ready, token, (slot, output));
    admit::Service::peer(backend.authority.issue(grant));
    Ok((fd, Flight::from(reserved)).into())
}
