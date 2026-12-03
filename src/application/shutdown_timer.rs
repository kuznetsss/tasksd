use std::time::Duration;

use tokio::{sync::watch, task::JoinHandle};
use tracing::info;

use crate::{application::ClientsConnectedNumberStream, tasks::RunningTasksNumberStream};

pub fn spawn_shutdown_timer<ShutdownFn>(
    timeout: Duration,
    mut tasks_number_stream: RunningTasksNumberStream,
    mut clients_connected_stream: ClientsConnectedNumberStream,
    shutdown: ShutdownFn,
) -> JoinHandle<()>
where
    ShutdownFn: FnOnce() + Send + 'static,
{
    info!("Starting shutdown timer with timeout: {timeout:?}");
    tokio::spawn(async move {
        let mut tasks_running = tasks_number_stream.borrow().0 > 0;
        let mut clients_connected = clients_connected_stream.borrow().0 > 0;
        loop {
            tokio::select! {
                t = is_task_running(&mut tasks_number_stream) => {
                    match t {
                        Ok(t) => {tasks_running = t;}
                        Err(_) => return,
                    };
                },
                c = is_client_connected(&mut clients_connected_stream) => {
                    match c {
                        Ok(c) => { clients_connected = c; }
                        Err(_) => return,
                    };
                },
                _ = tokio::time::sleep(timeout),
                    if !tasks_running && !clients_connected => break
            };
        }
        info!("No activity for {timeout:?}, shutting down");
        shutdown();
    })
}

async fn is_task_running(
    running_tasks_stream: &mut RunningTasksNumberStream,
) -> Result<bool, watch::error::RecvError> {
    running_tasks_stream.changed().await?;
    Ok(running_tasks_stream.borrow_and_update().0 > 0)
}

async fn is_client_connected(
    client_events_stream: &mut ClientsConnectedNumberStream,
) -> Result<bool, watch::error::RecvError> {
    client_events_stream.changed().await?;
    Ok(client_events_stream.borrow_and_update().0 > 0)
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;

    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    use crate::{application::ClientsConnectedNumber, tasks::RunningTasksNumber};

    const TIMEOUT: Duration = Duration::from_millis(10);

    fn init() -> (
        watch::Sender<RunningTasksNumber>,
        watch::Sender<ClientsConnectedNumber>,
        Arc<AtomicUsize>,
        JoinHandle<()>,
    ) {
        let (running_tasks_sender, running_tasks_receiver) = watch::channel(RunningTasksNumber(0));
        let (clients_connected_sender, clients_connected_receiver) =
            watch::channel(ClientsConnectedNumber(0));
        let shutdown_call_counter = Arc::new(AtomicUsize::new(0));
        let handle = spawn_shutdown_timer(
            TIMEOUT,
            running_tasks_receiver,
            clients_connected_receiver,
            {
                let shutdown_call_counter = shutdown_call_counter.clone();
                move || {
                    shutdown_call_counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
            },
        );

        (
            running_tasks_sender,
            clients_connected_sender,
            shutdown_call_counter,
            handle,
        )
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_is_called_when_no_events_happened() {
        let (_running_tasks_sender, _clients_connected_sender, shutdown_call_counter, handle) =
            init();

        let start = tokio::time::Instant::now();
        tokio::time::timeout(Duration::from_secs(1), handle)
            .await
            .unwrap()
            .unwrap();
        let elapsed = start.elapsed();
        assert!(elapsed >= TIMEOUT);
        assert!(elapsed < 2 * TIMEOUT);
        assert_eq!(shutdown_call_counter.load(Ordering::Relaxed), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_is_not_called_when_tasks_are_running() {
        let (running_tasks_sender, _clients_connected_sender, shutdown_call_counter, handle) =
            init();
        let mut handle = tokio_test::task::spawn(handle);
        running_tasks_sender.send(RunningTasksNumber(1)).unwrap();

        tokio::time::sleep(TIMEOUT * 2).await;
        assert!(handle.poll().is_pending());
        assert_eq!(shutdown_call_counter.load(Ordering::Relaxed), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_is_not_called_when_clients_are_connected() {
        let (_running_tasks_sender, clients_connected_sender, shutdown_call_counter, handle) =
            init();
        let mut handle = tokio_test::task::spawn(handle);
        clients_connected_sender
            .send(ClientsConnectedNumber(1))
            .unwrap();

        tokio::time::sleep(TIMEOUT * 2).await;
        assert!(handle.poll().is_pending());
        assert_eq!(shutdown_call_counter.load(Ordering::Relaxed), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_is_called_after_everything_is_finished() {
        let (running_tasks_sender, clients_connected_sender, shutdown_call_counter, handle) =
            init();
        let mut handle = tokio_test::task::spawn(handle);
        clients_connected_sender
            .send(ClientsConnectedNumber(1))
            .unwrap();
        running_tasks_sender.send(RunningTasksNumber(1)).unwrap();

        tokio::time::sleep(TIMEOUT * 2).await;
        assert!(handle.poll().is_pending());
        assert_eq!(shutdown_call_counter.load(Ordering::Relaxed), 0);

        running_tasks_sender.send(RunningTasksNumber(0)).unwrap();

        tokio::time::sleep(TIMEOUT * 2).await;
        assert!(handle.poll().is_pending());
        assert_eq!(shutdown_call_counter.load(Ordering::Relaxed), 0);

        clients_connected_sender
            .send(ClientsConnectedNumber(0))
            .unwrap();

        let start = tokio::time::Instant::now();
        tokio::time::timeout(Duration::from_secs(1), handle)
            .await
            .unwrap()
            .unwrap();
        let elapsed = start.elapsed();
        assert!(elapsed >= TIMEOUT);
        assert!(elapsed < 2 * TIMEOUT);
        assert_eq!(shutdown_call_counter.load(Ordering::Relaxed), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_is_not_called_when_receivers_are_dropped() {
        let (_, _, shutdown_call_counter, handle) = init();

        tokio::time::timeout(Duration::from_secs(1), handle)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(shutdown_call_counter.load(Ordering::Relaxed), 0);
    }
}
