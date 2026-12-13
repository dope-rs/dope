use dope_sys::io::reactor::{complete::flags::Flow, event::kind};

use crate::{
    driver::{
        self,
        retained::flight::{self, Target},
        route::{self, kind::Any},
    },
    io::{event::net::Owned, transfer::Len},
    ring::sealed::Receipt,
};

pub(super) mod echo;

#[must_use = "a validated flight completion must be committed"]
pub(crate) struct Complete<'d> {
    completion: super::Bound<'d, false>,
    driver: driver::Invariant<'d>,
    echo: flight::Echo,
}

impl<'d> Complete<'d> {
    pub(crate) fn bind(
        arena: &flight::Installed<'d>,
        receipt: Receipt<'d>,
        driver: &driver::Reference<'d>,
    ) -> Option<Self> {
        let done = arena.port.bind(&arena.builder.drain(), receipt)?;
        Some(Self {
            echo: flight::Echo::from_inner(done.wire()),
            completion: done,
            driver: driver.brand,
        })
    }

    pub(crate) fn end(self, flow: Flow) -> flight::Echo {
        if flow == Flow::Last {
            self.completion.last();
        }
        self.echo
    }

    pub(crate) fn routing(&self) -> (kind::Native, route::Route) {
        let target = self.completion.value();
        (target.kind, target.route)
    }

    pub(crate) fn target<K: kind::Flight>(&self, _: kind::Witness<K>) -> route::Erased<'d, K> {
        self.completion.value().bind(self.driver, self.echo)
    }

    pub(crate) fn settle<K: kind::Flight>(
        self,
        _: kind::Witness<K>,
        flow: Flow,
    ) -> route::Erased<'d, K> {
        let (driver, echo) = (self.driver, self.echo);
        self.result(flow).bind(driver, echo)
    }

    fn result(self, flow: Flow) -> Target {
        match flow {
            Flow::Last => self.completion.last(),
            Flow::More => self.completion.more(),
        }
    }

    pub(crate) fn reject(self, flow: Flow) -> route::Token {
        let target = self.result(flow);
        target.token::<Any>(target.route)
    }

    pub(crate) fn owned(
        self,
        _: kind::Witness<kind::SendOwned>,
        result: Result<Len, crate::Errno>,
    ) -> Owned<'d> {
        Owned::new(self.terminal(), result)
    }

    pub(crate) fn terminal(self) -> Terminal<'d> {
        Terminal {
            inner: self.completion.terminal(),
            driver: self.driver,
        }
    }
}

pub(crate) struct Terminal<'d> {
    pub(super) inner: super::Bound<'d, true>,
    pub(crate) driver: driver::Invariant<'d>,
}

impl<'d> Terminal<'d> {
    pub(crate) fn value(&self) -> Target {
        self.inner.value()
    }

    pub(crate) fn token<K: kind::Flight>(&self) -> route::Erased<'d, K> {
        self.value()
            .bind(self.driver, flight::Echo::from_inner(self.inner.wire()))
    }
}
