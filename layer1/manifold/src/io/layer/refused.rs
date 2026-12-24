use std::{error, fmt};

/// why there is no TLS, for whoever starts the program
#[derive(Debug)]
pub struct Refused(Box<str>);

impl Refused {
    pub fn new(why: impl fmt::Display) -> Self {
        Self(why.to_string().into())
    }
}

impl fmt::Display for Refused {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str(&self.0)
    }
}

impl error::Error for Refused {}
