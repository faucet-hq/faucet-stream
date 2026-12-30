//! `connect` reads a key file once and rejects a file that is not a key.
use faucet_common_spanner::SpannerConnection;

#[tokio::test]
async fn a_key_file_that_is_not_a_key_is_an_auth_error() {
    let dir = std::env::temp_dir().join(format!("faucet-spanner-key-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("sa.json");
    std::fs::write(&path, r#"{"type": "service_account"}"#).unwrap();
    let conn: SpannerConnection = serde_json::from_value(serde_json::json!({
        "project_id": "p",
        "instance": "i",
        "database": "d",
        "auth": {"type": "service_account_key_path", "config": {"path": path}},
    }))
    .unwrap();
    let err = conn.connect().await.err().expect("must fail");
    assert!(!err.to_string().is_empty());
    let err = conn.connect_admin().await.err().expect("must fail");
    assert!(!err.to_string().is_empty());
    std::fs::remove_dir_all(&dir).ok();
}
