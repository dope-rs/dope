pub(crate) const MAX_PLAINTEXT: usize = 1 << 14;
pub(crate) const MAX_TLS_RECORD: usize = 5 + MAX_PLAINTEXT + 256;
const FLIGHT_RECORDS: usize = 4;
pub(crate) const TLS_STAGING_CAP: usize = FLIGHT_RECORDS * MAX_TLS_RECORD;
