//! Driver-scoped cooperative async built by rustc.
//! [`Fiber`](dope::core::executor::task::Fiber) is the application async ABI: [`fiber!`] and [`fiber_fn`] retain Rust's async language and rustc state machines. Application awaits accept a `Fiber` bound to the same driver scope; immediately awaited non-move `async` scopes share the enclosing brand and budget. Standard future and waker machinery are a sealed compiler bridge, never an interoperability surface.
//! Compiler state owns suspended locals and cancellation. Repeated await regions share the driver's application budget; native completion and reclamation remain in the execution owner.

use dope::core;
use dope::core::dope_sys::table::token::host;
use dope::core::driver::retained::flight::Arena;
use dope::core::executor::task::Fiber;
use dope::core::executor::task::context;
use dope::core::executor::task::wait;
use dope::manifold;
pub mod net;
pub mod reply;

pub use dope;
pub use dope_gen::{fiber, fiber_fn};

type Reported = <Arena as host::raw::Drain>::Reported;
