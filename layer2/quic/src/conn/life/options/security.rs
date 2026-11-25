use crate::security::secrets;

#[derive(Default)]
pub(crate) struct Security {
    pub(crate) stateless_reset_secret: Option<secrets::Reset>,
    pub(crate) require_address_validation: bool,
    pub(crate) retry_token_secret: Option<secrets::Retry>,
}

