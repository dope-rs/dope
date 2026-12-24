use crate::resource;
use dope_manifold::log;
use std::{error, fmt};

/// every fault of a configuration
#[derive(Debug, Default)]
pub struct Faults(Vec<String>);

impl Faults {
    pub fn of<R: resource::Resource, L: log::Log>(config: R::Config<'_>) -> Result<(), Self> {
        let mut faults = Self::default();
        R::judge::<L>(config, &mut faults);
        match faults.0.is_empty() {
            true => Ok(()),
            false => Err(faults),
        }
    }

    pub fn add(&mut self, cause: impl fmt::Display) {
        self.0.push(cause.to_string());
    }
}

impl fmt::Display for Faults {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0.join("\n"))
    }
}

impl error::Error for Faults {}
