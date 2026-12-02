use o3::buffer::storage;
use dope::manifold::network::connection::egress::{self, reserve::exact};
use dope::manifold::network::connection::pool::send;
use o3::buffer::resident;

#[must_use]
pub enum Write<'d> {
    PortShuttingDown {
        payload: storage::Shared<resident::State<'d>>,
    },
    ConnectionUnavailable {
        payload: Option<storage::Shared<resident::State<'d>>>,
    },
    ConnectionClosed {
        payload: Option<storage::Shared<resident::State<'d>>>,
    },
    /// The connection failed after the write entered its send lifecycle.
    /// Exact wire causes are emitted once through `read`; this coarse result
    /// deliberately does not duplicate or borrow that cause.
    ConnectionFailed {
        payload: Option<storage::Shared<resident::State<'d>>>,
    },
    Rejected(send::Rejected<storage::Shared<resident::State<'d>>>),
    Invalid(o3::mem::Rejected<storage::Shared<resident::State<'d>>, dope::net::link::egress::load::Error>),
    Admission(o3::mem::Rejected<egress::NonEmpty<storage::Shared<resident::State<'d>>>, exact::Failure>),
}
