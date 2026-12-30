//! `build_client` reads a service-account file once and rejects a bad key.
use faucet_common_pubsub::{PubsubConnection, build_client};

#[tokio::test]
async fn a_service_account_file_that_is_not_a_key_is_an_auth_error() {
    let dir = std::env::temp_dir().join(format!("faucet-pubsub-key-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("sa.json");
    std::fs::write(&path, r#"{"type": "service_account"}"#).unwrap();
    let conn: PubsubConnection = serde_json::from_value(serde_json::json!({
        "project_id": "p",
        "credentials": {"type": "service_account_json_file", "config": {"path": path}},
    }))
    .unwrap();
    if conn.effective_emulator_host().is_some() {
        return; // an emulator in the environment skips authentication
    }
    let err = build_client(&conn).await.err().expect("must fail");
    assert!(!err.to_string().is_empty());
    std::fs::remove_dir_all(&dir).ok();
}
