use std::marker::PhantomData;

use o3::base::marker::ThreadBound;

mod sealed;

pub use sealed::head::Head;

/// A nonempty remainder of this exclusive cursor loan.
pub struct Pending<'s>(PhantomData<&'s mut &'s ThreadBound>);
