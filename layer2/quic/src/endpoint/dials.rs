use crate::{
    app,
    endpoint::{self, names},
    tls,
};
use dope::timer;
use dope_manifold::desk;
use dope_tls::rustls::{self, pki_types};
use std::{ops, sync};

struct Aim<'d, P> {
    target: endpoint::Target<'d, P>,
    outage: Option<desk::Outage>,
    begun: Option<timer::Tick>,
    due: timer::Due,
}

/// outgoing connections and their retries
pub(super) struct Dials<'d, P> {
    tls: Option<(tls::Fit<sync::Arc<rustls::ClientConfig>>, desk::Retry)>,
    aims: Vec<Aim<'d, P>>,
    pub(super) due: timer::Due,
}

pub(super) struct Attempt<'d, P> {
    pub(super) dial: u32,
    tls: tls::Fit<sync::Arc<rustls::ClientConfig>>,
    path: P,
    name: pki_types::ServerName<'d>,
    worker: Option<endpoint::Worker>,
    limit: timer::Span,
}

impl<'d, P: app::Path> Attempt<'d, P> {
    pub(super) fn begin<A: app::App<'d, Path = P>, const N: usize>(
        self,
        at: u32,
        names: &mut names::Names,
        now: timer::Tick,
    ) -> Result<(endpoint::Link<'d, A, N>, Result<(), crate::Error>), names::Taken> {
        use crate::{
            app::{Hold, params},
            codec::{Ids, Params},
            endpoint::net::{Budget, Net},
            stream::Side,
            tls::Hand,
        };
        let random = names.random();
        let first = match self.worker {
            Some(worker) => worker.id(random).into(),
            None => random.into(),
        };
        let id = names.issue(at)?;
        let ids = Ids {
            own: Some(id.into()),
            ..Params::NONE.ids
        };
        let said = params::<A>(ids, &self.path);
        let sizes = (A::MTU, A::DATA[1]);
        let mut net = Net::new(at, self.path, Budget::Open, (id, first), sizes, now);
        let hand = Hand::dial(&self.tls, self.name, &first, &said);
        let begun = hand.map(|hand| net.crypto.hand = Some(hand));
        let hold = Hold::new(Side::Client, self.dial);
        Ok((endpoint::Link::new(hold, net, now.after(self.limit)), begun))
    }
}

impl<'d, P: app::Path> Dials<'d, P> {
    pub(super) fn new(dial: Option<endpoint::Dial<'d, P>>) -> Result<Self, rustls::Error> {
        let Some(dial) = dial else {
            return Ok(Self {
                tls: None,
                aims: Vec::new(),
                due: timer::Due::NONE,
            });
        };
        let aim = |target| Aim {
            target,
            outage: None,
            begun: None,
            due: timer::Due::PAST,
        };
        Ok(Self {
            tls: Some((dial.tls.try_into()?, dial.retry)),
            aims: dial.targets.into_iter().map(aim).collect(),
            due: timer::Due::PAST,
        })
    }

    fn set(&mut self, dial: usize, due: timer::Due) {
        self.aims[dial].due = due;
        let first = |first: timer::Due, aim: &Aim<'_, P>| first.min(aim.due);
        self.due = self.aims.iter().fold(timer::Due::NONE, first);
    }

    pub(super) fn late(&mut self, now: timer::Tick, random: u32) -> Option<Attempt<'d, P>> {
        let (tls, law) = self.tls.as_ref()?;
        let dial = self.aims.iter().position(|aim| aim.due.is_past(now))?;
        let aim = &mut self.aims[dial];
        aim.begun = Some(now);
        let outage = aim
            .outage
            .get_or_insert_with(|| desk::Outage::new(now, random));
        let attempt = Attempt {
            dial: dial as u32,
            tls: tls.clone(),
            path: aim.target.path,
            name: aim.target.name.clone(),
            worker: aim.target.worker,
            limit: outage.limit(*law),
        };
        self.set(dial, timer::Due::NONE);
        Some(attempt)
    }

    pub(super) fn over(
        &mut self,
        dial: u32,
        opened: Option<timer::Tick>,
        next: ops::ControlFlow<()>,
        now: timer::Tick,
    ) {
        let (Some((_, law)), Some(aim)) = (&self.tls, self.aims.get_mut(dial as usize)) else {
            return;
        };
        if opened.is_some_and(|at| law.is_healed(at, now)) {
            aim.outage = None;
        }
        let begun = aim.begun.unwrap_or(now);
        let due = match &aim.outage {
            _ if next.is_break() => timer::Due::NONE,
            Some(outage) => outage.next(*law, begun),
            None => begun.after(timer::Span::ZERO),
        };
        self.set(dial as usize, due);
    }
}
