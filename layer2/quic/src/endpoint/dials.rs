use crate::{
    app,
    endpoint::{self, names},
};
use dope::timer;
use dope_manifold::desk;
use dope_tls::rustls::pki_types;
use std::ops;

struct Aim<'d, P> {
    target: endpoint::Target<'d, P>,
    caller: endpoint::Caller,
    /// `None`: it is called once
    law: Option<desk::Retry>,
    outage: Option<desk::Outage>,
    begun: Option<timer::Tick>,
    due: timer::Due,
    row: Option<u32>,
}

/// outgoing connections and their retries
pub(super) struct Dials<'d, P> {
    /// by the number of the call; the place of one that is over is free again
    aims: Vec<Option<Aim<'d, P>>>,
    pub(super) due: timer::Due,
}

pub(super) struct Attempt<'d, P> {
    pub(super) dial: u32,
    /// it is not called again
    pub(super) is_once: bool,
    caller: endpoint::Caller,
    path: P,
    name: pki_types::ServerName<'d>,
    worker: Option<endpoint::Worker>,
    /// its handshake is over by then
    pub(super) due: timer::Due,
}

impl<'d, P: app::Path> Attempt<'d, P> {
    pub(super) fn begin<A: app::App<'d, Path = P>, const N: usize>(
        self,
        at: u32,
        names: &mut names::Names,
        now: timer::Tick,
    ) -> Result<(endpoint::Link<'d, A, N>, Result<(), crate::Error>), names::Taken> {
        use crate::{
            app::{Hold, Limits, params},
            codec::{Ids, Params},
            endpoint::net::{Budget, Net},
            stream::Side,
            tls::Hand,
        };
        use dope_manifold::conn::Ranks;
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
        let said = params::<A>(Side::Client, ids, &self.path);
        let sizes = (A::MTU, Limits::of::<A>(Side::Client).data[1]);
        let mut net = Net::new(at, self.path, Budget::Open, (id, first), sizes, now);
        // whom we dial is no stranger: what we keep for it asks nobody
        let purse = Ranks::NONE;
        let loan = purse.earn(0, Hand::COST, now);
        let hand = Hand::dial(&self.caller.0, self.name, &first, &said, loan);
        let begun = hand.map(|hand| net.crypto.hand = Some(hand));
        let hold = Hold::new(Side::Client, self.dial);
        let link = endpoint::Link::new(hold, net, self.due, purse);
        Ok((link, begun))
    }
}

impl<'d, P: app::Path> Dials<'d, P> {
    pub(super) const NEW: Self = Self {
        aims: Vec::new(),
        due: timer::Due::NONE,
    };

    /// calls a target in the next turn, once or by the law for as long as it is lost
    pub(super) fn call(
        &mut self,
        target: endpoint::Target<'d, P>,
        caller: endpoint::Caller,
        law: Option<desk::Retry>,
    ) -> u32 {
        let at = self.aims.iter().position(Option::is_none);
        let at = at.unwrap_or_else(|| {
            self.aims.push(None);
            self.aims.len() - 1
        });
        self.aims[at] = Some(Aim {
            target,
            caller,
            law,
            outage: None,
            begun: None,
            due: timer::Due::PAST,
            row: None,
        });
        self.due = timer::Due::PAST;
        at as u32
    }

    fn settle(&mut self) {
        let dues = self.aims.iter().flatten().map(|aim| aim.due);
        self.due = dues.fold(timer::Due::NONE, timer::Due::min);
    }

    pub(super) fn late(&mut self, now: timer::Tick, random: u32) -> Option<Attempt<'d, P>> {
        let aims = self.aims.iter_mut().zip(0..);
        let mut aims = aims.filter_map(|(aim, dial)| Some((aim.as_mut()?, dial)));
        let (aim, dial) = aims.find(|own| own.0.due.is_past(now))?;
        aim.begun = Some(now);
        let limit = match aim.law {
            Some(law) => {
                let outage = || desk::Outage::new(now, random);
                aim.outage.get_or_insert_with(outage).limit(law)
            }
            None => timer::Span::NEVER,
        };
        let attempt = Attempt {
            dial,
            is_once: aim.law.is_none(),
            caller: aim.caller.clone(),
            path: aim.target.path,
            name: aim.target.name.clone(),
            worker: aim.target.worker,
            due: now.after(limit),
        };
        aim.due = timer::Due::NONE;
        self.settle();
        Some(attempt)
    }

    fn aim(&mut self, dial: u32) -> Option<&mut Option<Aim<'d, P>>> {
        self.aims.get_mut(dial as usize)
    }

    /// the connection to this target stands or shakes hands in `row`
    pub(super) fn begun(&mut self, dial: u32, row: u32) {
        if let Some(Some(aim)) = self.aim(dial) {
            aim.row = Some(row);
        }
    }

    /// where the connection to this target lies; one that has not begun is not called any more
    pub(super) fn quit(&mut self, dial: u32) -> Option<u32> {
        let place = self.aim(dial)?;
        let row = place.as_ref()?.row;
        if row.is_none() {
            *place = None;
            self.settle();
        }
        row
    }

    pub(super) fn over(
        &mut self,
        dial: u32,
        opened: Option<timer::Tick>,
        next: ops::ControlFlow<()>,
        now: timer::Tick,
    ) {
        let Some(place) = self.aim(dial) else {
            return;
        };
        let Some(aim) = place else {
            return;
        };
        aim.row = None;
        if let Some(law) = aim.law {
            if opened.is_some_and(|at| law.is_healed(at, now)) {
                aim.outage = None;
            }
            let begun = aim.begun.unwrap_or(now);
            aim.due = match &aim.outage {
                _ if next.is_break() => timer::Due::NONE,
                Some(outage) => outage.next(law, begun),
                None => begun.after(timer::Span::ZERO),
            };
        } else {
            *place = None;
        }
        self.settle();
    }
}
