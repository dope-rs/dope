use rustls::{client::ClientConnectionData, server::ServerConnectionData};
use std::ops::DerefMut;
use std::sync::Arc;

use crate::tls::client;
pub(super) use contract::Contract;

mod contract;

/// Closed endpoint role; each opened connection owns its protocol state.
pub trait Protocol: Sized + DerefMut<Target = rustls::ConnectionCommon<Self::Data>> {
    type Config;
    type Data;

    #[doc(hidden)]
    const SEND_ON_OPEN: bool;

    #[doc(hidden)]
    fn open(config: &Self::Config, seal: Contract) -> Result<Self, crate::Error>;
}

impl Protocol for rustls::ServerConnection {
    type Config = Arc<rustls::ServerConfig>;
    type Data = ServerConnectionData;
    const SEND_ON_OPEN: bool = false;

    fn open(config: &Self::Config, _seal: Contract) -> Result<Self, crate::Error> {
        let mut conn = rustls::ServerConnection::new(Arc::clone(config))?;
        conn.reject_early_data();
        Ok(conn)
    }
}

impl Protocol for rustls::ClientConnection {
    type Config = client::Plan;
    type Data = ClientConnectionData;
    const SEND_ON_OPEN: bool = true;

    fn open(config: &Self::Config, _seal: Contract) -> Result<Self, crate::Error> {
        let alpn = config.try_alpn()?;
        Ok(rustls::ClientConnection::new_with_alpn(
            Arc::clone(&config.config),
            config.name.clone(),
            alpn,
        )?)
    }
}
