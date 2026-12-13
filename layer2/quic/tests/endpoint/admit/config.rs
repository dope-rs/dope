use dope_quic::conn::life::accept;
use dope_quic::errors::Connect;
use dope_tls::config::keys::Identity;

#[test]
fn rejects_partial_early() {
    let client = Identity::try_public(&[0x92; 32]).expect("client public key");
    let server = Identity::from_seed(&[0x91; 32]).expect("server signing key");
    let mut config = server.server_auth(client).expect("mutual TLS policy");
    config.max_early_data_size = 1;
    assert!(matches!(
        accept::Authority::<0>::new(config, Default::default()),
        Err(Connect::InvalidConfig)
    ));
}
