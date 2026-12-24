use crate::{codec, path};

/// why nothing can be sent now
#[derive(Clone, Copy, Debug)]
pub(crate) enum Block {
    Window,
    Budget,
    Clock(u64),
    Page,
    Credit,
    Enough,
}

/// why a packet was not sent: blocked or failed
#[derive(Clone, Copy, Debug)]
pub(crate) enum Stop {
    Block(Block),
    Broken(codec::Code),
}

impl Block {
    pub(in crate::endpoint) const fn is_shared(self) -> bool {
        !matches!(self, Self::Credit)
    }
}

impl Stop {
    pub(in crate::endpoint) fn block<T>(
        result: Result<T, Self>,
    ) -> Result<Result<T, Block>, codec::Code> {
        match result {
            Ok(value) => Ok(Ok(value)),
            Err(Self::Block(block)) => Ok(Err(block)),
            Err(Self::Broken(code)) => Err(code),
        }
    }
}

impl From<path::Wait> for Block {
    fn from(wait: path::Wait) -> Self {
        match wait {
            path::Wait::Window => Self::Window,
            path::Wait::Until(at) => Self::Clock(at),
        }
    }
}

impl From<Block> for Stop {
    fn from(block: Block) -> Self {
        Self::Block(block)
    }
}

impl From<codec::Code> for Stop {
    fn from(code: codec::Code) -> Self {
        Self::Broken(code)
    }
}
