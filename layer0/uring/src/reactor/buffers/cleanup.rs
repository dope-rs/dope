use dope_sys::{
    io::{Close, Retry},
    memory::{Error, Failure},
};
use o3::mem::Rejected;

use crate::reactor::{buffers, mappings};

#[derive(Debug)]
pub struct Cleanup {
    current: mappings::Unmap,
    context: Option<mappings::Region>,
}

#[derive(Debug)]
pub struct Create {
    primary: Error,
    cleanup: Option<Cleanup>,
}

/// Live mappings after a failure has been returned to their owning caller.
#[derive(Debug)]
pub struct Pending {
    pub(super) current: mappings::Region,
    pub(super) context: Option<mappings::Region>,
}

impl Failure for Cleanup {
    fn failure(&self) -> Error {
        self.current.failure()
    }
}

impl Retry for Cleanup {
    type Failure = Error;
    type Owner = Pending;

    fn recover(self) -> Rejected<Self::Owner, Error> {
        let (current, cause) = self.current.recover().into_parts();
        Rejected::new(
            Pending {
                current,
                context: self.context,
            },
            cause,
        )
    }
}

impl Close for Pending {
    type State = Cleanup;

    fn try_close(self) -> Result<(), Self::State> {
        let Self { current, context } = self;
        match current.try_close() {
            Ok(()) => match context {
                Some(context) => context.try_close().map_err(Cleanup::region),
                None => Ok(()),
            },
            Err(current) => Err(Cleanup { current, context }),
        }
    }
}

impl Cleanup {
    pub(in crate::reactor) fn region(current: mappings::Unmap) -> Self {
        Self {
            current,
            context: None,
        }
    }
}

impl Create {
    pub(super) fn close(mut self, context: buffers::Context) -> Self {
        let context = context.into_region();
        match &mut self.cleanup {
            Some(cleanup) => cleanup.context = Some(context),
            None => self.cleanup = context.try_close().err().map(Cleanup::region),
        }
        self
    }
}
impl From<mappings::Open> for Create {
    fn from(state: mappings::Open) -> Self {
        match state {
            mappings::Open::Failure(primary) => Self {
                primary,
                cleanup: None,
            },
            mappings::Open::Cleanup { primary, current } => Self {
                primary,
                cleanup: Some(Cleanup::region(current)),
            },
        }
    }
}

impl Create {
    pub fn into_parts(self) -> (Error, Option<Cleanup>) {
        (self.primary, self.cleanup)
    }
}
