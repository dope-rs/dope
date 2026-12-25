use crate::file::{self, firm};
use std::borrow;

/// the end of a file that grows: what is sent stays, and goes behind all that others have written
///
/// ```
/// use dope_fiber::file::{Dir, Fault};
///
/// #[dope_fiber::fiber]
/// async fn note(home: Dir, line: &str) -> Result<(), Fault> {
///     let mut book = home.append("2026/12.log").await?;
///     book.send(format!("{line}\n").into_bytes()).await?;
///     book.sync().await
/// }
/// ```
pub struct Tail {
    goes: file::Goes,
    firm: firm::Firm,
}

impl Tail {
    pub(super) const fn new(goes: file::Goes, firm: firm::Firm) -> Self {
        Self { goes, firm }
    }

    /// up to 64 KB lie together, whoever else writes; one that has failed leaves the next one alone
    pub fn send<'b>(&mut self, bytes: impl Into<borrow::Cow<'b, [u8]>>) -> file::Sent<'_> {
        self.goes.lost = None;
        self.goes.send(Some(bytes.into().into_owned()))
    }

    /// what was sent survives the end of the system
    #[dope_gen::fiber(crate = crate)]
    pub async fn sync(&mut self) -> Result<(), file::Fault> {
        self.goes.send(None).await?;
        self.firm.sync().await
    }
}
