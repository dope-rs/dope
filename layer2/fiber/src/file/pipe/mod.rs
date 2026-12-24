//! the bytes of a stream, between its connection and the fiber that holds it

use crate::file::wires;
use std::rc;

mod come;
mod end;
mod line;
mod out;
mod over;
mod read;
mod say;
mod told;

pub use come::Come;
pub use end::End;
pub use out::Out;
pub use over::Over;
pub use read::Read;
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
///         out.send(&bytes).await?;
///     }
///     out.finish().await
/// }
/// ```
pub struct Pipe {
    pub come: Come,
    pub out: Out,
}

/// the peer gave the stream up, with this code, or its connection is over
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Cut(pub Option<u64>);

/// where the bytes of a half come from, or go to
enum Side {
    Line(rc::Rc<line::Line>),
    Link(rc::Rc<wires::Link>),
}

impl Pipe {
    /// a pipe, and the end that a protocol turns
    pub fn pair() -> (Self, End) {
        let line = rc::Rc::<line::Line>::default();
        let come = Come::new(Side::Line(line.clone()));
        let out = Out::new(Side::Line(line.clone()));
        (Self { come, out }, End(line))
    }
}

impl From<wires::Link> for Pipe {
    fn from(link: wires::Link) -> Self {
        let link = rc::Rc::new(link);
        Self {
            come: Come::new(Side::Link(link.clone())),
            out: Out::new(Side::Link(link)),
        }
    }
}
