//! fibers of one worker: async functions that may borrow

mod branch;
mod exit;
mod fiber;
mod frame;
mod op;
mod sealed;
mod service;
mod turn;

pub mod ask;
pub mod file;
pub mod mutex;
pub mod notify;
pub mod place;
pub mod resource;
pub mod several;
pub mod time;

pub use branch::Branch;
pub use exit::Exit;
pub use fiber::Fiber;
pub use frame::{
    Frame,
    loan::Loan,
    look::{Await, Look},
};
pub use op::Op;
pub use sealed::gate::{Gate, Gated, Lease};
pub use service::Service;
pub use turn::{Turn, lent::Lent};

/// an operation from a block of statements
///
/// ```
/// use dope_fiber::{block, time::sleep};
/// use std::time::Duration;
///
/// let both = block! {
///     sleep(Duration::from_millis(1)).await;
///     sleep(Duration::from_millis(2)).await;
/// };
/// ```
///
/// an `await` inside a macro of your own is not supported
///
/// ```compile_fail
/// macro_rules! twice {
///     ($value:expr) => { [$value, $value] };
/// }
///
/// let both = dope_fiber::block! { twice!(std::future::ready(1).await) };
/// ```
pub use dope_gen::block;
/// an async function whose last argument is the frame of its caller
///
/// ```
/// use dope_fiber::{Frame, time::sleep};
/// use std::time::Duration;
///
/// #[dope_fiber::body]
/// async fn late(text: &str, fiber: &mut Frame) -> usize {
///     sleep(Duration::from_millis(1)).await;
///     text.len()
/// }
/// ```
///
/// ```compile_fail
/// #[dope_fiber::body]
/// async fn late(text: &str) -> usize {
///     text.len()
/// }
/// ```
pub use dope_gen::body;
/// an async function that returns an operation
///
/// ```
/// use dope_fiber::time::sleep;
/// use std::time::Duration;
///
/// #[dope_fiber::fiber]
/// async fn late(text: &str) -> usize {
///     sleep(Duration::from_millis(1)).await;
///     text.len()
/// }
/// ```
///
/// ```compile_fail
/// #[dope_fiber::fiber]
/// fn late(text: &str) -> usize {
///     text.len()
/// }
/// ```
///
/// an attribute with an unknown effect is refused
///
/// ```compile_fail
/// #[dope_fiber::fiber]
/// #[ignore]
/// async fn late() {}
/// ```
pub use dope_gen::fiber;
/// a `Service` from its one method; without a resource it takes `_none: ()`
///
/// ```
/// use dope_fiber::{resource::signal::Stop, time::sleep};
/// use std::time::Duration;
///
/// struct Tick(u64);
///
/// #[dope_fiber::service]
/// impl Tick {
///     async fn serve(&mut self, stop: Stop) -> u64 {
///         while stop.told().now_or_never().await.is_none() {
///             sleep(Duration::from_secs(1)).await;
///             self.0 += 1;
///         }
///         self.0
///     }
/// }
/// ```
///
/// several resources are nested pairs, and so are their configurations
///
/// ```
/// use dope::native::Engine;
/// use dope_fiber::{Exit, Service as _, file::Dir, resource::signal::Stop};
/// use std::path::Path;
///
/// struct Pair;
///
/// #[dope_fiber::service]
/// impl Pair {
///     async fn serve(&mut self, stop: Stop, _site: Dir, _home: Dir) -> bool {
///         stop.told().now_or_never().await.is_some()
///     }
/// }
///
/// fn main() -> Result<(), Exit> {
///     let here = Path::new(".");
///     assert!(!Pair.run::<Engine, (), 1>(((), (here, here)))?);
///     Ok(())
/// }
/// ```
///
/// ```compile_fail
/// struct Tick(u64);
///
/// #[dope_fiber::service]
/// impl Tick {
///     async fn serve(&self, start: u64) -> u64 {
///         self.0 + start
///     }
/// }
/// ```
///
/// `serve` stands alone in its impl
///
/// ```compile_fail
/// struct Tick(u64);
///
/// #[dope_fiber::service]
/// impl Tick {
///     async fn serve(&mut self, start: u64) -> u64 {
///         self.next() + start
///     }
///
///     fn next(&self) -> u64 {
///         self.0 + 1
///     }
/// }
/// ```
///
/// each resource needs a name and a type
///
/// ```compile_fail
/// struct Tick(u64);
///
/// #[dope_fiber::service]
/// impl Tick {
///     async fn serve(&mut self, (start, step): (u64, u64)) -> u64 {
///         self.0 + start + step
///     }
/// }
/// ```
pub use dope_gen::service;
