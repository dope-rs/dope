use std::fmt;

/// why TLS has ended a connection, for logs
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Fault(&'static str);

impl From<&'static str> for Fault {
    fn from(why: &'static str) -> Self {
        Self(why)
    }
}

impl fmt::Display for Fault {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str(self.0)
    }
}
