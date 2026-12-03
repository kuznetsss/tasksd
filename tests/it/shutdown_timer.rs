use std::time::Duration;

use crate::common::{TestContextBuilder, api::TaskStartResponse};

#[tokio::test(start_paused = true)]
async fn shutdown_timer_shuts_down_application() {
    let timeout = 123;
    let mut ctx = TestContextBuilder::new()
        .adjust_cli_args(|cli| {
            cli.shutdown_period = Some(timeout);
        })
        .build()
        .unwrap();
    let timeout = Duration::from_secs(timeout);

    let start = tokio::time::Instant::now();
    let app_handle = ctx.spawn_app_run();
    let shutdown_handle = ctx.spawn_shutdown_watcher();
    tokio::time::sleep(timeout).await;
    tokio::time::timeout(Duration::from_secs(1), async move {
        shutdown_handle.await.unwrap();
        app_handle.await.unwrap();
    })
    .await
    .unwrap();
    let elapsed = start.elapsed();
    assert!(elapsed >= timeout);
    assert!(elapsed < timeout + Duration::from_secs(2));
}

#[tokio::test(start_paused = true)]
async fn shutdown_timer_doesnt_go_off_when_client_is_connected() {
    let timeout = 1;
    let mut ctx = TestContextBuilder::new()
        .adjust_cli_args(|cli| {
            cli.shutdown_period = Some(timeout);
        })
        .build()
        .unwrap();
    let timeout = Duration::from_secs(timeout);

    let app_handle = ctx.spawn_app_run();
    let shutdown_handle = ctx.spawn_shutdown_watcher();
    let _client = ctx.make_client().await;

    tokio::time::sleep(3 * timeout).await;

    assert!(!app_handle.is_finished());
    assert!(!shutdown_handle.is_finished());
}

#[tokio::test(start_paused = true)]
async fn shutdown_timer_doesnt_go_off_when_task_is_running() {
    let timeout = 1;
    let mut ctx = TestContextBuilder::new()
        .adjust_cli_args(|cli| {
            cli.shutdown_period = Some(timeout);
        })
        .build()
        .unwrap();
    let timeout = Duration::from_secs(timeout);

    let app_handle = ctx.spawn_app_run();
    let shutdown_handle = ctx.spawn_shutdown_watcher();
    let mut client = ctx.make_client().await;

    client.task_start("cat", &[], false).await.unwrap();
    let response: TaskStartResponse = client.read_struct().await.unwrap();
    assert_eq!(response.id, client.last_id());
    drop(client);

    tokio::time::sleep(3 * timeout).await;

    assert!(!app_handle.is_finished());
    assert!(!shutdown_handle.is_finished());
}
