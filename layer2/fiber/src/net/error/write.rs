use dope::manifold::network::conn::egress;
use dope::manifold::network::conn::egress::reserve::exact;
use dope::manifold::network::conn::pool::send;
use dope::net::link::egress::load;
use o3::buffer::resident;
use o3::buffer::storage;
use o3::mem::Rejected;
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
    Invalid(Rejected<storage::Shared<resident::State<'d>>, load::Error>),
    Admission(Rejected<egress::NonEmpty<storage::Shared<resident::State<'d>>>, exact::Failure>),
}
