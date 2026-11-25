use std::convert::Infallible;

use dope_test::harness::scenario::TIMEOUT;
use engine::core::driver::storage;
use fibers::{BlockOn as _, abi};

use crate::common::{
    fibers::{App, Dummy},
    macros::Text,
};

#[fibers::fiber_fn('d, crate = ::fibers)]
pub(crate) async fn attributed<'d>() {}

pub(crate) fn expression<'d>() -> impl abi::Fiber<'d, Output = ()> {
    fibers::fiber!('d, crate = ::fibers => async move {})
}

use engine::runtime::{
    executor,
    executor::{drive, session},
    topology::lending,
};

pub struct Check<'report> {
    pub(crate) report: &'report mut session::Completion,
}

impl<'a, 'report> executor::Op<Text<'a>, ()> for Check<'report> {
    type Output = lending::Result<'report, Infallible, Result<(), drive::Error>>;

    fn run<'scope, 'life, 'p, 'd>(
        self,
        storage: storage::Loan<'life, 'p, 'd, Text<'a>>,
        session: session::Session<'scope, 'life, 'd, ()>,
    ) -> Self::Output
    where
        'd: 'p,
        'p: 'life,
        'life: 'scope,
        Self: 'd,
        Text<'a>: 'd,
        (): 'd,
    {
        let domain = storage.pinned().get_ref();
        assert_eq!((domain.0.0, domain.1), ("renamed", 7));
        let completed = match session.admit(None) {
            Ok(session) => session.with_quiesce(
                App { dummy: Dummy },
                TIMEOUT,
                |mut app| {
                    app.block_on(expression())?;
                    app.block_on(attributed())
                },
            ),
            Err(failed) => failed.complete(),
        };
        completed.finish(self.report)
    }
}
