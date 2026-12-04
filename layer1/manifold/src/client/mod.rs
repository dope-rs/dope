pub mod app;
pub mod attempt;
pub mod session;
pub mod side;

pub mod close;
pub mod conn;
pub mod deadline;
pub mod port;

use crate::network::conn::egress;

pub const IOV_CAP: usize = egress::IOV_CAP;
