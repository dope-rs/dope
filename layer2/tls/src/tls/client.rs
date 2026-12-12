use std::{ops, sync::Arc};

use o3::{
    alloc::{self, BoxSliceExt as _, array},
    base::marker::ThreadBound,
};
use rustls::{ClientConfig, pki_types::ServerName};

/// A worker-owned client target. Clones retain its native configuration and session cache.
#[derive(Clone, Debug)]
pub struct Plan {
    pub config: Arc<ClientConfig>,
    pub name: ServerName<'static>,
    _bound: ThreadBound,
}

impl<C: Into<Arc<ClientConfig>>, N: Into<ServerName<'static>>> From<(C, N)> for Plan {
    fn from((config, name): (C, N)) -> Self {
        Self {
            config: config.into(),
            name: name.into(),
            _bound: ThreadBound::NEW,
        }
    }
}

impl Plan {
    pub fn try_alpn(&self) -> Result<Vec<Vec<u8>>, alloc::Exhausted> {
        let source = self.config.alpn_protocols.as_slice();
        let mut fill = array::raw::Fill::new(array::Plan::from_slice(source).try_allocate(())?);
        loop {
            fill = match fill.next() {
                ops::ControlFlow::Continue(vacant) => {
                    let protocol = Box::<[u8]>::try_copy(&source[vacant.index()])?;
                    vacant.insert(protocol.into_vec())
                }
                ops::ControlFlow::Break(block) => return Ok(block.into_vec()),
            };
        }
    }
}
