use ccxt_connectivity::ConnectivityConfig;

#[test]
fn example_configuration_parses_and_validates() {
    let text = include_str!("../examples/connectivity.toml");
    let config: ConnectivityConfig = toml::from_str(text).expect("example TOML must parse");
    config.validate().expect("example TOML must validate");

    let policy = config
        .policies
        .get("resilient_public")
        .expect("resilient policy");
    assert_eq!(policy.stages.len(), 4);
    assert_eq!(policy.stages[0].resolver, "system");
    assert_eq!(policy.stages[1].resolver, "cloudflare_doh");
}

#[test]
fn every_connector_has_an_independent_policy_binding() {
    let text = include_str!("../examples/connectivity.toml");
    let config: ConnectivityConfig = toml::from_str(text).expect("example TOML must parse");

    assert_eq!(
        config.connectors["binance.spot.public"].policy,
        "resilient_public"
    );
    assert_eq!(config.connectors["bybit.public"].policy, "resilient_public");
}
