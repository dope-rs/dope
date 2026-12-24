use std::{io, path};

/// a self-signed certificate for `localhost` and 127.0.0.1, and its key
pub struct Cert {
    pub cert: path::PathBuf,
    pub key: path::PathBuf,
}

impl Cert {
    pub const TEXT: &str = "\
-----BEGIN CERTIFICATE-----
MIIBmDCCAT6gAwIBAgIUX+ynT8RQgtclYCIu9M9Q+ANRATUwCgYIKoZIzj0EAwIw
FDESMBAGA1UEAwwJbG9jYWxob3N0MCAXDTI2MTIyMzA5MjIwMVoYDzIxMjYxMTI5
MDkyMjAxWjAUMRIwEAYDVQQDDAlsb2NhbGhvc3QwWTATBgcqhkjOPQIBBggqhkjO
PQMBBwNCAASWzpi/xGgKt9Fbyy1qBJs9+1TtkmfaYddcX4czTJiFmObcSwVxc0ZK
mKjAcx3HpnEVb7iZrCWKKQ83KBS7Ifk7o2wwajAdBgNVHQ4EFgQUqmpF2C9ckPhP
iIYRb5+n3R14t+4wHwYDVR0jBBgwFoAUqmpF2C9ckPhPiIYRb5+n3R14t+4wGgYD
VR0RBBMwEYIJbG9jYWxob3N0hwR/AAABMAwGA1UdEwEB/wQCMAAwCgYIKoZIzj0E
AwIDSAAwRQIgceE1TYBYQbAKFQu+gGSyTBy1N9z4mdQ3RlEJ7RTD5rkCIQCMiu7l
FhcOXl034MJLlSn6s92UyTT39KYiwTPXw9ji3w==
-----END CERTIFICATE-----
";

    pub const KEY: &str = "\
-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgF9Vjnyy39IqsfKsK
QEPjNWTmzBsgw6ZdzaiR+BSur9GhRANCAASWzpi/xGgKt9Fbyy1qBJs9+1Ttkmfa
YddcX4czTJiFmObcSwVxc0ZKmKjAcx3HpnEVb7iZrCWKKQ83KBS7Ifk7
-----END PRIVATE KEY-----
";

    /// writes both to `dir`, the key readable by its owner only
    pub fn new(dir: &path::Path) -> io::Result<Self> {
        use std::{
            fs::{OpenOptions, write},
            io::Write as _,
            os::unix::fs::OpenOptionsExt as _,
        };
        let pair = Self {
            cert: dir.join("cert"),
            key: dir.join("key"),
        };
        write(&pair.cert, Self::TEXT)?;
        let mut own = OpenOptions::new();
        own.create(true).truncate(true).write(true).mode(0o600);
        own.open(&pair.key)?.write_all(Self::KEY.as_bytes())?;
        Ok(pair)
    }
}
