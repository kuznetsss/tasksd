use std::time::Duration;

use tokio::{sync::broadcast, task::JoinHandle};
use tokio_util::sync::CancellationToken;

use crate::{application::ClientsConnectedNumber, tasks::RunningTasksNumber};

pub struct ShutdownTimer<ShutdownFn> {
    timeout: Duration,
    task_events_stream: broadcast::Receiver<RunningTasksNumber>,
    client_events_stream: broadcast::Receiver<ClientsConnectedNumber>,
    shutdown: ShutdownFn,
}

impl<ShutdownFn> ShutdownTimer<ShutdownFn>
where
    ShutdownFn: FnOnce() + Clone + Send + 'static,
{
    pub fn new(
        timeout: Duration,
        task_events_stream: broadcast::Receiver<RunningTasksNumber>,
        client_events_stream: broadcast::Receiver<ClientsConnectedNumber>,
        shutdown: ShutdownFn,
    ) -> Self {
        Self {
            timeout,
            task_events_stream,
            client_events_stream,
            shutdown,
        }
    }

    pub fn run(self) -> JoinHandle<()> {
        let mut task_events_stream = self.task_events_stream;
        let mut client_events_stream = self.client_events_stream;
        let cancel = CancellationToken::new();
        let shutdown = {
            let cancel = cancel.clone();
            let shutdown = self.shutdown;
            move || {
                shutdown();
                cancel.cancel();
            }
        };
        let timeout = self.timeout;
        tokio::spawn(async move {
            cancel
                .run_until_cancelled(async move {
                    let mut tasks_running = false;
                    let mut clients_connected = false;
                    let mut timer_handle = None;
                    loop {
                        if !tasks_running && !clients_connected {
                            if timer_handle.is_none() {
                                let shutdown = shutdown.clone();
                                timer_handle = Some(tokio::spawn(async move {
                                    tokio::time::sleep(timeout).await;
                                    shutdown();
                                }));
                            }
                        } else if let Some(h) = timer_handle {
                            h.abort();
                            timer_handle = None;
                        }

                        tokio::select! {
                            t = Self::is_task_running(&mut task_events_stream) => {
                                match t {
                                    Ok(t) => tasks_running = t,
                                    Err(_) => break,
                                }
                            }
                            c = Self::is_client_connected(&mut client_events_stream) => {
                                match c {
                                    Ok(c) => clients_connected = c,
                                    Err(_) => break,
                                }
                            }
                        };
                    }
                })
                .await;
        })
    }

    async fn is_task_running(
        task_events_stream: &mut broadcast::Receiver<RunningTasksNumber>,
    ) -> Result<bool, broadcast::error::RecvError> {
        task_events_stream.recv().await.map(|t| t.0 > 0)
    }

    async fn is_client_connected(
        client_events_stream: &mut broadcast::Receiver<ClientsConnectedNumber>,
    ) -> Result<bool, broadcast::error::RecvError> {
        client_events_stream.recv().await.map(|c| c.0 > 0)
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    use super::*;

    const TIMEOUT: Duration = Duration::from_millis(10);

    fn init() -> (
        broadcast::Sender<RunningTasksNumber>,
        broadcast::Sender<ClientsConnectedNumber>,
        ShutdownTimer<impl FnOnce() + Clone + Send + 'static>,
        Arc<AtomicUsize>,
    ) {
        const CHANNEL_CAPACITY: usize = 10;
        let (task_events_sender, task_events_receiver) = broadcast::channel(CHANNEL_CAPACITY);
        let (application_events_sender, application_events_receiver) =
            broadcast::channel(CHANNEL_CAPACITY);
        let shutdown_call_counter = Arc::new(AtomicUsize::new(0));
        let shutdown_timer = ShutdownTimer::new(
            TIMEOUT,
            task_events_receiver,
            application_events_receiver,
            {
                let shutdown_call_counter = shutdown_call_counter.clone();
                move || {
                    shutdown_call_counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
            },
        );

        (
            task_events_sender,
            application_events_sender,
            shutdown_timer,
            shutdown_call_counter,
        )
    }

    #[tokio::test]
    async fn shutdown_is_called_when_no_events_happened() {
        let (
            _task_events_sender,
            _application_events_sender,
            shutdown_timer,
            shutdown_call_counter,
        ) = init();
        let handle = shutdown_timer.run();

        tokio::time::timeout(Duration::from_secs(1), handle)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(shutdown_call_counter.load(Ordering::Relaxed), 1);
    }
}
