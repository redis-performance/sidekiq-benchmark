//! Run with an isolated TLS Redis endpoint via tests/tls_fixture.sh.
use anyhow::Result;
use std::time::{SystemTime, UNIX_EPOCH};

#[tokio::test]
#[ignore = "requires QUEUE_TLS_URL and QUEUE_TLS_CA"]
async fn records_replacement_after_connection_loss_without_losing_queued_work() -> Result<()> {
    let url = std::env::var("QUEUE_TLS_URL")?;
    let group = match std::env::var("QUEUE_TLS_GROUP")?.as_str() {
        "X25519" => bench_tls::Group::X25519,
        "X25519MLKEM768" => bench_tls::Group::Hybrid,
        other => anyhow::bail!("unexpected fixture group {other}"),
    };
    let options = bench_tls::Options {
        group: Some(group),
        ca: Some(std::env::var("QUEUE_TLS_CA")?.into()),
        ..Default::default()
    };
    let _summary = bench_tls::initialize(&options, true, false, &["p50".to_owned()])?;
    let client = redis::Client::open(url)?;
    let mut consumer = client.get_multiplexed_async_connection().await?;
    let mut control = client.get_multiplexed_async_connection().await?;
    let key = format!(
        "tls-reconnect-{}-{}",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
    );
    let id: i64 = redis::cmd("CLIENT")
        .arg("ID")
        .query_async(&mut consumer)
        .await?;
    redis::cmd("RPUSH")
        .arg(&key)
        .arg("job-1")
        .query_async::<()>(&mut control)
        .await?;
    let killed: i64 = redis::cmd("CLIENT")
        .arg("KILL")
        .arg("ID")
        .arg(id)
        .query_async(&mut control)
        .await?;
    assert_eq!(killed, 1);
    assert!(redis::cmd("PING")
        .query_async::<String>(&mut consumer)
        .await
        .is_err());
    let mut replacement = client.get_multiplexed_async_connection().await?;
    let job: String = redis::cmd("LPOP")
        .arg(&key)
        .query_async(&mut replacement)
        .await?;
    assert_eq!(job, "job-1");
    assert_eq!(
        redis::cmd("LLEN")
            .arg(&key)
            .query_async::<usize>(&mut replacement)
            .await?,
        0
    );
    let stats = bench_tls::snapshot().unwrap();
    assert_eq!(stats["handshakes"]["observations"], 3);
    assert_eq!(stats["handshakes"]["failed"], 0);
    assert_eq!(stats["handshakes"]["unfinished"], 0);
    Ok(())
}
