//! Live MySQL checks for MCP table import auto-widening.
//!
//! Set `DBX_LIVE_TABLE_IMPORT_MYSQL_CONNECTION_JSON` to an isolated writable
//! MySQL `ConnectionConfig` JSON whose database is disposable for this test.
use std::sync::Arc;

use dbx_core::{
    models::connection::ConnectionConfig,
    persistence::secret_codec::SecretKeyPolicy,
    storage::{McpGlobalPolicy, Storage},
};
use dbx_mcp::{DbxBackend, DbxMcpServer, LocalBackend, McpScope};
use rmcp::{model::CallToolRequestParams, ServiceExt};
use serde_json::{json, Map, Value};

#[test]
#[ignore = "requires DBX_LIVE_TABLE_IMPORT_MYSQL_CONNECTION_JSON for a disposable MySQL database"]
fn mysql_table_import_auto_widens_numeric_then_alpha_column() {
    // The import MCP future is too large for the default test-thread stack in
    // debug builds; run it on a dedicated thread with a larger stack.
    let handle = std::thread::Builder::new()
        .name("mysql-table-import-widening-live".to_string())
        .stack_size(32 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("build live MySQL test runtime")
                .block_on(run_mysql_table_import_auto_widens_numeric_then_alpha_column());
        })
        .expect("spawn live MySQL test thread");
    if let Err(panic) = handle.join() {
        std::panic::resume_unwind(panic);
    }
}

async fn run_mysql_table_import_auto_widens_numeric_then_alpha_column() {
    let connection: ConnectionConfig =
        serde_json::from_str(&std::env::var("DBX_LIVE_TABLE_IMPORT_MYSQL_CONNECTION_JSON").expect("set env")).unwrap();
    let database = connection.database.clone().filter(|value| !value.trim().is_empty()).expect("connection database");
    let directory = tempfile::tempdir().expect("temporary directory");
    let db_path = directory.path().join("dbx.db");
    let storage = Storage::open_with_secret_key_policy(&db_path, SecretKeyPolicy::ManagedDataDir).await.unwrap();
    storage.add_connection_for_mcp(connection.clone()).await.unwrap();
    storage
        .save_mcp_global_policy(&McpGlobalPolicy { read_only: false, allow_dangerous_sql: true, ..Default::default() })
        .await
        .unwrap();
    drop(storage);

    let csv_path = directory.path().join("numeric_then_alpha.csv");
    let mut contents = String::from("ICCID,MSISDN\n");
    for index in 0..100 {
        contents.push_str(&format!("123456789012345{index:02},1380000{index:04}\n"));
    }
    contents.push_str("LS-003,1380000101\n");
    std::fs::write(&csv_path, contents).unwrap();

    let table = format!("dbx_widen_{}", uuid::Uuid::new_v4().simple());
    let backend = Arc::new(LocalBackend::open(&db_path).await.unwrap());
    let server = DbxMcpServer::with_runtime_options(backend.clone(), McpScope::default(), false);
    let (server_transport, client_transport) = tokio::io::duplex(16 * 1024);
    let server_task = tokio::spawn(async move { server.serve(server_transport).await });
    let client = ().serve(client_transport).await.unwrap();
    let arguments = json!({
        "connection_id": connection.id,
        "database": database,
        "table": table,
        "file_path": csv_path.to_string_lossy(),
        "create_table": true
    })
    .as_object()
    .cloned()
    .unwrap_or_else(Map::new);
    let result = client
        .peer()
        .call_tool(CallToolRequestParams::new("dbx_import_table_data").with_arguments(arguments))
        .await
        .expect("call import tool");
    let text = result.content[0].as_text().expect("text response").text.clone();
    assert_ne!(result.is_error, Some(true), "{text}");
    assert!(text.contains("Auto-widened 1 column(s)"), "{text}");
    assert!(text.contains("ICCID"), "{text}");
    let structured = result.structured_content.expect("structured content");
    assert_eq!(structured["rowsImported"], 101);
    assert_eq!(structured["rowsFailed"], 0);
    assert_eq!(structured["widenedColumns"][0]["column"], "ICCID");

    let columns = backend
        .execute_query(&connection, &database, &format!("SHOW COLUMNS FROM `{table}`"), None, Some(10))
        .await
        .unwrap();
    let iccid_type = columns
        .rows
        .iter()
        .find(|row| row.first().and_then(Value::as_str) == Some("ICCID"))
        .and_then(|row| row.get(1))
        .and_then(Value::as_str)
        .expect("ICCID column type");
    assert!(iccid_type.eq_ignore_ascii_case("text"), "{iccid_type}");

    client.cancel().await.unwrap();
    server_task.abort();
    backend
        .execute_query(&connection, &database, &format!("DROP TABLE IF EXISTS `{table}`"), None, Some(10))
        .await
        .unwrap();
}
