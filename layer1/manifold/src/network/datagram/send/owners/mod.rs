use dope_core::driver::route::{self, kind::Send};

mod queued;
pub use queued::Queued;

pub type Flight<'d, ID> = route::Operation<'d, <ID as route::Materialize<Send>>::With, Send>;
