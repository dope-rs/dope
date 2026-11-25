use dope::{
    core::driver::{
        life::{
            creation::Attempt,
        },
        settings,
    },
    manifold::timing::Throughput,
    runtime::executor::{self, Build as _},
};
use dope_dns::config;
use dope_test::scope::Run;
pub mod common;

use dope::core::driver::life::domain;
use dope_dns::storage::{Error, Plan};
use o3::depot::index::bitmap;

use crate::common::{Extent, fixture};

#[test]
fn rejects_foreign_extent() {
    let mut create = Attempt::new();
    let servers = config::Servers::try_new([fixture::SERVER]).expect("fixture servers");
    let source = Plan::new(fixture::configure(servers, 1)).expect("source plan");
    let servers = config::Servers::try_new([fixture::SERVER]).expect("fixture servers");
    let target = Plan::new(fixture::configure(servers, 1)).expect("target plan");
    let generation =
        ().try_build(&mut create, settings::Config::for_profile::<Throughput>())
            .ok()
            .expect("executor construction");
    let mut teardown = domain::Teardown::default();
    let result = executor::try_enter(
        generation,
        &mut teardown,
        Extent { source, target },
        Run::new(|_, _| ()),
        |report| fixture::shutdown(report).expect("DNS shutdown"),
    );
    assert!(matches!(
        result,
        Err(domain::Error::Storage(domain::Rejected {
            cause: Error::Entries(bitmap::Error {
                index: 2,
                capacity: 2
            }),
            ..
        }))
    ));
}
