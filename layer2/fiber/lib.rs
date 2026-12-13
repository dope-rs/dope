//! Driver-scoped cooperative async built by rustc.
//! [`Fiber`](crate::task::Fiber) is the application async ABI: [`fiber!`] and [`fiber_fn`] retain Rust's async language and rustc state machines. Application awaits accept a `Fiber` bound to the same driver scope; immediately awaited non-move `async` scopes share the enclosing brand and budget. Standard future and waker machinery are a sealed compiler bridge, never an interoperability surface.
//! Compiler state owns suspended locals and cancellation. Repeated await regions share the driver's application budget; native completion and reclamation remain in the execution owner.

use dope::core;
use dope::core::{Errno, driver, executor::signal};
pub mod file;
pub mod session;
pub mod task;
use crate::task::context;
use crate::task::wait;
use dope::core::ring::{Engine, Spec};
use dope::manifold;
pub mod net;
pub mod reply;

pub use dope;
pub use dope_fiber_gen::{fiber, fiber_fn, probe};

type Reported = <Engine as Spec>::Reported;
