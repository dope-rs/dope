//! bytes in their order up to an end, whoever gives or takes them

mod come;
mod cut;
mod end;
mod line;
mod out;
mod over;
mod piece;
mod read;
mod room;
mod say;
mod told;

pub use come::Come;
pub use cut::Cut;
pub use end::End;
pub use out::Out;
pub use read::Read;
pub use room::Room;
pub use say::Say;
pub use told::Told;

/// the two halves of a stream, each given up by itself
///
/// ```
/// use dope_fiber::file::pipe::{Cut, Pipe};
///
/// #[dope_fiber::fiber]
/// async fn echo(Pipe { mut come, mut out }: Pipe) -> Result<(), Cut> {
///     while let Some(bytes) = come.read().await? {
///         out.send(bytes).await?;
///     }
///     out.finish().await
/// }
/// ```
pub struct Pipe {
    pub come: Come,
    pub out: Out,
}

impl Pipe {
    /// a pipe, and the end that a protocol turns
    pub fn pair() -> (Self, End) {
        use crate::file::pipe::line::{Hears, Line, Speaks};
        use std::rc::Rc;
        let line = Rc::<Line>::default();
        let come = Hears(line.clone()).into();
        let out = Speaks(line.clone()).into();
        (Self { come, out }, End(line))
    }
}
