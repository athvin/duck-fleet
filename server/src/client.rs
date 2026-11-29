pub use duckfleet::client::*;

pub(crate) fn cli_client(endpoint: &str, token: &str) -> Result<Client, RemoteError> {
    Client::with_user_agent(
        endpoint,
        token,
        concat!("duckfleet/", env!("CARGO_PKG_VERSION")),
    )
}

pub(crate) async fn open_cli(
    endpoint: &str,
    token: &str,
    name: &str,
    compute: Option<serde_json::Value>,
    context: Option<serde_json::Value>,
    retry_seconds: u64,
) -> Result<RemoteConnection, RemoteError> {
    RemoteConnection::open_with(
        cli_client(endpoint, token)?,
        name,
        compute,
        context,
        retry_seconds,
    )
    .await
}
