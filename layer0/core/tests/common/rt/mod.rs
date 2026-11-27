use dope_core::{
    driver,
    driver::{
        life::{self},
        schedule::{clock, state},
        settings,
    },
};
use dope_test::reclaim::Events;
use dope_test::scope::{Driver, Error};

pub mod profile;

use std::time;

use settings::demands::slots;
use state::scope;

pub struct Runtime {
    pub config: settings::Config,
}

pub fn finish(result: Result<(), Error<'_, ()>>) {
    result
        .as_ref()
        .map_err(Error::cause)
        .expect("driver lifecycle");
}

impl Runtime {
    pub fn run(self, run: impl for<'a, 'd> FnOnce(&mut life::Scope<'a, 'd, Events>)) {
        let mut reports = Events(Vec::new());
        self.with_scope(run, &mut reports, finish);
        let reports = reports.0;
        assert!(
            reports.is_empty(),
            "unexpected reclaimed operations: {reports:?}"
        );
    }

    pub fn with_scope<Report: dope_core::io::Report>(
        self,
        run: impl for<'a, 'd> FnOnce(&mut life::Scope<'a, 'd, Report>),
        policy: &mut Report,
        finish: impl for<'owner> FnOnce(Result<(), Error<'owner, ()>>),
    ) {
        Driver::new(self.config).with_scope(run, policy, finish)
    }

    pub fn with_driver<Report: dope_core::io::Report>(
        self,
        run: impl for<'a, 'd> FnOnce(&'a mut driver::Local<'d>),
        policy: &mut Report,
        finish: impl for<'owner> FnOnce(Result<(), Error<'owner, ()>>),
    ) {
        Driver::new(self.config).with_driver(run, policy, finish)
    }

    pub fn with_turn<Report: dope_core::io::Report>(
        self,
        run: impl for<'turn, 'scope, 'd> FnOnce(
            &'turn mut scope::Guard<'scope, 'd>,
            &'turn mut driver::Local<'d>,
        ),
        policy: &mut Report,
        finish: impl for<'owner> FnOnce(Result<(), Error<'owner, ()>>),
    ) {
        self.with_scope(
            |scope| {
                let (_, ctx, mut sched) = scope.split();
                let mut active = sched.begin_at(clock::Sample::new(time::Instant::now()));
                run(&mut active, ctx.context());
            },
            policy,
            finish,
        )
    }

    pub fn throughput() -> Self {
        Self {
            config: settings::Config::for_profile::<profile::Throughput>(),
        }
    }

    pub fn for_profile<P: settings::Profile>() -> Self {
        let config = settings::Config::for_profile::<P>();
        Self { config }
    }

    pub fn quic<const SLOTS: u16, const BYTES: u32>() -> Self {
        let receive = settings::Datagram::fixed::<SLOTS, BYTES>();
        let config = settings::Config::new(
            settings::QueueLayout::fixed::<256, 1024>(),
            settings::Schedule::DEFAULT,
            settings::FileSlots::fixed::<0, 16>(),
            receive.receive(),
            settings::Domain::fixed::<2>(),
            settings::Progress::Prompt,
        );
        Self { config }
    }

    pub fn timers(mut self, cap: slots::Slots) -> Self {
        use settings::demands::Schedule;
        let schedule = settings::Schedule::fixed::<0, 0>()
            .resolve(Schedule::new(self.config.schedule().ready(), cap));
        self.config = self.config.set_schedule(schedule);
        self
    }

    pub const fn config(&self) -> settings::Config {
        self.config
    }

    pub fn queue_layout(mut self, queues: settings::QueueLayout) -> Self {
        self.config = self.config.with_queues(queues);
        self
    }

    pub fn file_slots(mut self, slots: settings::FileSlots) -> Self {
        self.config = self.config.with_files(slots);
        self
    }
}

pub mod thread;

pub mod route;
