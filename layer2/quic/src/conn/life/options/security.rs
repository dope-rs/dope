use crate::security::secrets;

#[derive(Clone, Default)]
pub struct Security {
    pub(crate) stateless_reset_secret: Option<secrets::Reset>,
    pub validation: Option<super::Validation>,
}

impl Security {
    pub fn reset(&mut self, value: Option<[u8; 32]>) {
        self.stateless_reset_secret = value.map(secrets::Reset);
    }
}
