use dope_test::harness::signals::Progress as _;

use crate::common::manifold::client::connect::{
    Error,
    open::{DeferredWire, Probe, State},
};

pub struct Deferred;

impl State for Deferred {
    type Wire = DeferredWire;

    fn connected(app: &Probe<'_, Self>) {
        app.gate.hit();
    }

    fn prepared(app: &Probe<'_, Self>) {
        let ready = app.gate.hits();
        if ready != 1 {
            app.audit.faults.record(Error::Prepared(ready).into());
        }
    }

    fn cleared(app: &Probe<'_, Self>) {
        let ready = app.gate.hits();
        if ready != 1 {
            app.audit.faults.record(Error::Closed(ready).into());
        }
    }

    fn retired(app: &Probe<'_, Self>) {
        let ready = app.gate.hits();
        if ready != 1 {
            app.audit.faults.record(Error::Drained(ready).into());
        }
    }
}
