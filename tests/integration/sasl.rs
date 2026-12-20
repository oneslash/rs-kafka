use super::*;

use kafkang::client::{KafkaClient, SaslConfig};

#[test]
fn test_sasl_plaintext_load_metadata_succeeds() {
    if secure_mode() != "sasl_plaintext" {
        return;
    }

    let _ = tracing_subscriber::fmt::try_init();
    let mut client = new_kafka_client();
    client.load_metadata_all().unwrap();
}

#[test]
fn test_sasl_plaintext_wrong_password_fails() {
    if secure_mode() != "sasl_plaintext" {
        return;
    }

    let _ = tracing_subscriber::fmt::try_init();

    let hosts = vec![bootstrap_host().to_owned()];
    let mut client = KafkaClient::new(hosts);
    client.set_sasl_config(Some(SaslConfig::plain("kafkang", "wrong-password")));

    let err = client.load_metadata_all().unwrap_err();
    match err {
        kafkang::Error::Kafka(kafkang::error::KafkaCode::SaslAuthenticationFailed) => {}
        // Some broker configurations close the connection on auth failure, which surfaces
        // as an EOF/peer-reset I/O error rather than a connection refusal or timeout.
        kafkang::Error::UnexpectedEOF => {}
        kafkang::Error::Io(io_err)
            if matches!(
                io_err.kind(),
                std::io::ErrorKind::UnexpectedEof
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::BrokenPipe
            ) => {}
        other => panic!("expected SASL auth failure, got {other:?}"),
    }
}
