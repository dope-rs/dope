use std::{mem::MaybeUninit, ptr};

use dope_sys::io::reactor::event;
use o3::{
    base::cell::region,
    buffer::{resident::Domain, storage::provided},
    mem::slot::Vacant,
};

use crate::driver::{
    life::{
        self,
        domain::{
            Generation, Place,
            launch::{Issuer, Stage, Start},
            sealed,
        },
        epochs::Closed,
    },
    settings,
};

pub(super) struct Frame<'d, A: provided::Arenas, Report> {
    pub(super) place: &'d mut Place,
    pub(super) report: &'d mut MaybeUninit<Report>,
    pub(super) roots: provided::Roots<'d, A>,
    pub(super) domain: &'d mut Domain,
    pub(super) config: settings::Config,
    pub(super) seed: region::Seed<'d>,
}

impl<'d, A: provided::Arenas, Report: Default + event::Report<Event = crate::Reported>>
    Frame<'d, A, Report>
{
    pub(super) fn run<I: Send, R: Send>(
        self,
        input: I,
        entry: impl for<'a> FnOnce(I, Start<'a, 'd, A, Report>) -> R + Send,
    ) -> (R, Option<Result<Closed, life::Failure>>) {
        let ready = match Generation::try_new(self.config, self.place) {
            Err(error) => return (entry(input, Err(error)), None),
            Ok(ready) => ready.0.detach(),
        };
        let root = sealed::activate(ready);
        let mut report = Vacant::new(self.report).insert(Report::default());
        let observer = ptr::from_mut(report.get_mut());
        // SAFETY: the observer is fixed until the consumed core releases its loan.
        let (core, seed) = root.enter(unsafe { &mut *observer }, self.seed);
        let mut issuer = Issuer(Ok(core));
        let result = entry(
            input,
            Ok(Stage {
                roots: self.roots,
                issuer: &mut issuer,
                domain: self.domain,
                seed,
            }),
        );
        let retired = issuer.0.and_then(life::Core::try_retire);
        (result, Some(retired))
    }
}
