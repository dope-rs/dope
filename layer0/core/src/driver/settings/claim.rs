use crate::driver::{
    route, settings,
    settings::{demands, demands::slots::Slots, errors},
};

/// Hard resource demand of one statically installed component.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub struct Claim {
    routes: settings::Routes,
    files: demands::Files,
    streams: Slots,
    receive: demands::Receive,
    resident_domains: settings::Domain,
    schedule: settings::Schedule,
}

impl Claim {
    pub const fn new(routes: settings::Routes) -> Self {
        Self {
            routes,
            files: demands::Files::ZERO,
            streams: Slots::ZERO,
            receive: demands::Receive::ZERO,
            resident_domains: settings::Domain::ZERO,
            schedule: settings::Schedule::ZERO,
        }
    }

    /// Adds descriptor demand for accepted and outbound domains.
    #[must_use]
    pub const fn files(mut self, files: demands::Files) -> Self {
        self.files = files;
        self
    }

    #[must_use]
    pub const fn streams(mut self, count: Slots) -> Self {
        self.streams = count;
        self
    }

    /// Adds cross-backend receive buffers including backend framing.
    #[must_use]
    pub const fn receive(mut self, receive: demands::Receive) -> Self {
        self.receive = receive;
        self
    }

    /// Adds stable resident domains for retained byte budgets.
    #[must_use]
    pub const fn domains(mut self, domains: settings::Domain) -> Self {
        self.resident_domains = domains;
        self
    }

    #[must_use]
    pub const fn schedule(mut self, schedule: settings::Schedule) -> Self {
        self.schedule = schedule;
        self
    }
}

/// Accumulated hard requirements for one exact driver domain.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Needs {
    claim: Claim,
    streams: [u32; route::CAPACITY],
}

impl Default for Needs {
    fn default() -> Self {
        Self::new()
    }
}

impl Needs {
    pub const fn new() -> Self {
        Self {
            claim: Claim::new(settings::Routes::EMPTY),
            streams: [0; route::CAPACITY],
        }
    }

    pub fn include(mut self, next: Claim) -> Result<Self, errors::Claim> {
        if let Some(route) = self.claim.routes.overlap(next.routes) {
            return Err(errors::Claim::DuplicateRoute(route));
        }
        if next.streams != Slots::ZERO {
            let Some(span) = next.routes.span() else {
                return Err(errors::Claim::StreamRoute);
            };
            if span.first != span.last {
                return Err(errors::Claim::StreamRoute);
            }
            self.streams[span.first as usize] = next.streams.raw();
        }
        self.claim.routes = self.claim.routes.join(next.routes);
        self.claim.files = self.claim.files.merge(next.files)?;
        self.claim.streams = self
            .claim
            .streams
            .checked_add(next.streams)
            .map_err(errors::Claim::SchedulerStreamsOverflow)?;
        self.claim.receive = self.claim.receive.merge(next.receive)?;
        self.claim.resident_domains = self.claim.resident_domains.combine(next.resident_domains)?;
        self.claim.schedule = self.claim.schedule.merge(next.schedule)?;
        Ok(self)
    }

    /// Builds and validates a complete typed resource tree in one operation.
    pub fn from_tree(tree: &impl settings::Resource) -> Result<Self, errors::Claim> {
        tree.include_in(Self::new())
    }

    /// Resolves hard requirements against a profile baseline. Component
    /// demands can enlarge, but never silently shrink, the selected profile.
    pub fn resolve<P: settings::Profile>(&self) -> Result<settings::Config, errors::Claim> {
        self.apply_to(settings::Config::for_profile::<P>())
    }

    /// Resolves a fully controlled topology using its declared receive pool
    /// rather than the profile floor. This decision belongs to the topology,
    /// never to an independently reusable component claim.
    pub fn exact<P: settings::Profile>(&self) -> Result<settings::Config, errors::Claim> {
        self.apply_exact(settings::Config::for_profile::<P>())
    }

    /// Applies component requirements to a caller-supplied baseline. This is
    /// used by process runtimes that add protocol listeners to a larger custom
    /// driver layout without discarding either side's resource contract.
    pub fn apply_to(&self, baseline: settings::Config) -> Result<settings::Config, errors::Claim> {
        let receive = baseline.receive().resolve(self.claim.receive)?;
        self.apply(baseline, receive)
    }

    pub fn apply_exact(
        &self,
        baseline: settings::Config,
    ) -> Result<settings::Config, errors::Claim> {
        let receive = settings::Receive::exact(self.claim.receive)?;
        self.apply(baseline, receive)
    }

    fn apply(
        &self,
        baseline: settings::Config,
        receive: settings::Receive,
    ) -> Result<settings::Config, errors::Claim> {
        let base = baseline.file_slots();
        let files = base.resolve(self.claim.files)?;

        let base = baseline.schedule();
        let schedule = base.resolve(self.claim.schedule);

        let domains = baseline.domains().resolve(self.claim.resident_domains);

        Ok(baseline
            .with_files(files)
            .add_streams(&self.streams, self.claim.streams)?
            .set_schedule(schedule)
            .with_receive(receive)
            .with_domains(domains))
    }
}
