use crate::{chore, worker};
use dope::{queue, timer, wake};
use dope_sys::ring;
use o3::{proof::region, store::layout};
use std::{error, fmt, ops};

/// calls a service once: `Once::after(delay).run(service)`
pub struct Once(timer::Span);

impl dope::Io for Once {
    type Input<'a> = timer::Tick;
    type Output<'a> = ();
}

#[derive(Debug)]
pub enum Error {
    Bell(layout::Starved),
    Ring(ring::Refuse),
    Stop(worker::Stopped),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bell(_) => f.write_str("no memory for a worker"),
            Self::Ring(cause) => write!(f, "cannot open an io_uring: {cause}"),
            Self::Stop(cause) => cause.fmt(f),
        }
    }
}

impl error::Error for Error {}

impl Once {
    pub const fn after(delay: timer::Span) -> Self {
        Self(delay)
    }

    pub fn run(self, service: impl dope::Service<Io = Self>) -> Result<(), Error> {
        use dope_sys::ring::{Depth, Plan};
        use std::num::NonZeroU32;
        let plan = Plan {
            entries: Depth::fixed::<4>(),
            returns: Depth::fixed::<4>(),
            files: NonZeroU32::MIN,
        };
        let mut bell = wake::Bell::new().map_err(Error::Bell)?;
        let alarm = Call {
            delay: Some(self.0),
            service,
        };
        queue::Ring::mount(&plan, &mut bell, alarm)
            .map_err(Error::Ring)?
            .map_err(Error::Stop)
    }
}

struct Call<S> {
    delay: Option<timer::Span>,
    service: S,
}

impl<S: dope::Service<Io = Once>> queue::Start for Call<S> {
    type Store = wake::Bell;
    type Bed<'d>
        = ()
    where
        Self: 'd;
    type Out = Result<(), worker::Stopped>;

    fn start<'d>(
        self,
        ring: &mut queue::Ring<'d>,
        _: region::Sprout<'d, ()>,
        bell: &'d mut wake::Bell,
        _: &'d mut (),
    ) -> Self::Out
    where
        Self: 'd,
    {
        use crate::worker::Worker;
        let mut work = Worker {
            ring,
            bell,
            kinds: (),
            host: (),
        };
        work.drive(&mut chore::Chores::new(self, &mut ()))
    }
}

impl<'d, S: dope::Service<Io = Once>> chore::Chore<'d> for Call<S> {
    type Host = ();
    type Work = ();
    type Out = ();

    fn turn(
        &mut self,
        _: &mut (),
        _: &mut (),
        now: timer::Tick,
        _: wake::Wake<'d>,
    ) -> ops::ControlFlow<(), timer::Due> {
        match self.delay.take() {
            Some(delay) => ops::ControlFlow::Continue(now.after(delay)),
            None => {
                self.service.serve(now);
                ops::ControlFlow::Break(())
            }
        }
    }
}
