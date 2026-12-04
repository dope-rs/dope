use dope_quic::conn::life::accept;
use dope_quic::errors::Connect;
use dope_tls::config::keys::Identity;
use o3::depot::capacity;

#[test]
fn reconfigures_early_data() {
    let client = Identity::try_public(&[0x92; 32]).expect("client public key");
    let server = Identity::from_seed(&[0x91; 32]).expect("server signing key");
    let mut config = server.server_auth(client).expect("mutual TLS policy");
    let auth: accept::Authority = accept::Authority::with_early(
        config.clone(),
        Default::default(),
        capacity::Limit::fixed::<64>(),
    )
    .expect("early-data authority");
    auth.reconfigure(config.clone())
        .expect("disable early data");
    config.max_early_data_size = 1;
    assert!(matches!(
        auth.reconfigure(config.clone()),
        Err(Connect::InvalidConfig)
    ));
    config.max_early_data_size = u32::MAX;
    config.send_tls13_tickets = 1;
    auth.reconfigure(config).expect("enable early data");
}
