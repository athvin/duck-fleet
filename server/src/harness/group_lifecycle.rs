use super::{Ctx, request_json};
use anyhow::{Context, Result, ensure};
use reqwest::Method;
use serde_json::{Value, json};
use std::time::{Duration, Instant};
use uuid::Uuid;

pub(super) async fn exercise(ctx: &Ctx) -> Result<()> {
    let client = ctx.client()?;
    let inv = Uuid::new_v4().to_string();
    let size = json!({"cpu":1,"memory":"768Mi","disk":"2Gi"});
    let declared = request_json(
        &client,
        Method::POST,
        "/v1/compute-groups",
        Some(&json!({"invocation_id":inv,"name":"checks","compute":size})),
    )
    .await?;
    let lease = declared["generation"]
        .as_str()
        .context("missing generation")?;
    let lease_path = format!("/v1/compute-groups/{lease}");
    let request = |model: &str| json!({"compute":size,"context":{"dbt":{"invocation_id":inv,"node_id":model,"compute_group":{"name":"checks","generation":lease}}},"tags":{"team":"test"}});
    let renew = client.clone();
    let renew_path = lease_path.clone();
    let (stop, mut done) = tokio::sync::oneshot::channel::<()>();
    let keeper = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut done => break,
                _ = tokio::time::sleep(Duration::from_secs(20)) => {
                    renew.request(Method::POST,&renew_path,None,Duration::from_secs(5)).await?;
                }
            }
        }
        Ok::<(), duckfleet::client::RemoteError>(())
    });
    let started = Instant::now();
    let now = chrono::Utc::now();
    let from =
        (now - chrono::Duration::minutes(2)).to_rfc3339_opts(chrono::SecondsFormat::Micros, true);
    let until =
        (now + chrono::Duration::hours(1)).to_rfc3339_opts(chrono::SecondsFormat::Micros, true);
    let members = async {
        let first = open_member(&client, &request("test.group.first")).await?;
        let session = first["session_id"].as_str().context("first session")?;
        let pod = first["placement"]["worker_id"]
            .as_str()
            .context("first pod")?;
        // Drop a real HTTP request while the first session still owns the
        // lease. Its node must never acquire a member row after the first closes.
        let leaving = client.clone();
        let canceled = request("test.group.disconnected");
        let mut abandoned = tokio::spawn(async move { open_member(&leaving, &canceled).await });
        ensure!(
            tokio::time::timeout(Duration::from_millis(450), &mut abandoned)
                .await
                .is_err(),
            "a waiting member opened before cancellation"
        );
        abandoned.abort();
        ensure!(
            abandoned.await.is_err_and(|e| e.is_cancelled()),
            "client did not disconnect"
        );
        let pending = client.clone();
        let second = request("test.group.second");
        let mut waiting = tokio::spawn(async move { open_member(&pending, &second).await });
        ensure!(
            tokio::time::timeout(Duration::from_millis(450), &mut waiting)
                .await
                .is_err(),
            "a second live member was admitted"
        );
        let query = |sql: &str| json!({"request_id":Uuid::new_v4(),"sql":sql});
        let statement = format!("/v1/sessions/{session}/queries");
        client
            .request(
                Method::POST,
                &statement,
                Some(&query("create temp table group_private as select 1 n")),
                Duration::from_secs(30),
            )
            .await?;
        request_json(
            &client,
            Method::DELETE,
            &format!("/v1/sessions/{session}"),
            None,
        )
        .await?;
        let second = waiting.await??;
        let other = second["session_id"].as_str().context("second session")?;
        ensure!(
            other != session && second["placement"]["worker_id"] == pod,
            "member session or physical placement changed incorrectly"
        );
        let statement = format!("/v1/sessions/{other}/queries");
        let err = client
            .request(
                Method::POST,
                &statement,
                Some(&query("select * from group_private")),
                Duration::from_secs(30),
            )
            .await
            .unwrap_err();
        ensure!(
            err.failure_kind.as_deref() == Some("sql_error"),
            "temporary state leaked between members"
        );
        client
            .request(
                Method::POST,
                &statement,
                Some(&query("select 42")),
                Duration::from_secs(30),
            )
            .await?;
        request_json(
            &client,
            Method::DELETE,
            &format!("/v1/sessions/{other}"),
            None,
        )
        .await?;
        Ok::<_, anyhow::Error>(pod.to_owned())
    }
    .await;
    let _ = stop.send(());
    let release = client
        .request(Method::DELETE, &lease_path, None, Duration::from_secs(15))
        .await;
    keeper.await??;
    let pod = members?;
    release?;
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let sql = format!(
            "SELECT group_name,group_members,ended_at FROM duckfleet_system.compute_history WHERE requested_at >= $1 AND requested_at < $2 AND invocation_id='{inv}' AND pod_name='{pod}'"
        );
        let records = request_json(
            &client,
            Method::POST,
            "/v1/system/query",
            Some(&json!({"sql":sql,"parameters":[from,until]})),
        )
        .await?;
        if let Some(row) = records["rows"].as_array().and_then(|r| r.first())
            && !row[2].is_null()
        {
            ensure!(
                row[0] == "checks" && records["rows"].as_array().map(Vec::len) == Some(1),
                "wrong physical group history"
            );
            let memberships: Value =
                serde_json::from_str(row[1].as_str().context("group members JSON")?)?;
            ensure!(
                memberships.as_array().map(Vec::len) == Some(2),
                "expected two retained members"
            );
            break;
        }
        ensure!(Instant::now() < deadline, "group pod did not retire");
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    let sql = format!(
        "SELECT COUNT(*) FROM duckfleet_system.usage WHERE observed_at >= $1 AND observed_at < $2 AND invocation_id='{inv}' AND meter_name='isolated_reserved'"
    );
    let events = request_json(
        &client,
        Method::POST,
        "/v1/system/query",
        Some(&json!({"sql":sql,"parameters":[from,until]})),
    )
    .await?;
    ensure!(
        events["rows"] == json!([["1"]]),
        "expected one reservation for both sessions: {events}"
    );
    println!(
        "PASS: two separate group sessions reused one pod and generated one reservation in {:.3} seconds",
        started.elapsed().as_secs_f64()
    );
    Ok(())
}

async fn open_member(client: &duckfleet::client::Client, body: &Value) -> Result<Value> {
    let bytes = client
        .request(
            Method::POST,
            "/v1/sessions",
            Some(body),
            duckfleet::client::OPEN_TIMEOUT,
        )
        .await?;
    Ok(serde_json::from_slice(&bytes)?)
}
