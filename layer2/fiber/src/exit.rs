use std::{error, fmt};

/// the error of a `main`, printed with its causes
pub struct Exit(String);

impl<E: error::Error> From<E> for Exit {
    fn from(cause: E) -> Self {
        use dope::Away;
        let mut text = cause.to_string();
        let mut next = cause.source();
        while let Some(cause) = next.filter(|cause| !cause.is::<Away>()) {
            text = format!("{text}: {cause}");
            next = cause.source();
        }
        Self(text)
    }
}

impl fmt::Debug for Exit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
