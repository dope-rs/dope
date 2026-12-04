use crate::security::secrets;

#[derive(Default)]
pub struct Security {
    pub(crate) stateless_reset_secret: Option<secrets::Reset>,
    pub(crate) require_address_validation: bool,
    pub(crate) retry_token_secret: Option<secrets::Retry>,
}

impl Security {
    pub fn reset(&mut self, value: Option<[u8; 32]>) {
        self.stateless_reset_secret = value.map(secrets::Reset);
    }

    pub fn retry(&mut self, secret: [u8; 32]) {
        self.require_address_validation = true;
        self.retry_token_secret = Some(secrets::Retry(secret));
    }

    pub fn validation(&mut self, secret: [u8; 32]) {
        self.retry_token_secret = Some(secrets::Retry(secret));
    }
}
