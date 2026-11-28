use std::time::Duration;

use tokio::{sync::broadcast, task::JoinHandle};
use tokio_util::sync::CancellationToken;

use crate::{application::ApplicationEvent, tasks::TaskManagerEvent};

pub struct ShutdownTimer<ShutdownFn> {
    timeout: Duration,
    task_events_stream: broadcast::Receiver<TaskManagerEvent>,
    client_events_stream: broadcast::Receiver<ApplicationEvent>,
    shutdown: ShutdownFn,
}

impl<ShutdownFn> ShutdownTimer<ShutdownFn>
where
    ShutdownFn: FnOnce() + Clone + Send + 'static,
{
    pub fn new(
        timeout: Duration,
        task_events_stream: broadcast::Receiver<TaskManagerEvent>,
        client_events_stream: broadcast::Receiver<ApplicationEvent>,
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
        task_events_stream: &mut broadcast::Receiver<TaskManagerEvent>,
    ) -> Result<bool, broadcast::error::RecvError> {
        task_events_stream.recv().await.map(|event| match event {
            TaskManagerEvent::TaskCreated => true,
            TaskManagerEvent::TaskFinished {
                running_tasks_number,
            } => running_tasks_number > 0,
        })
    }

    async fn is_client_connected(
        client_events_stream: &mut broadcast::Receiver<ApplicationEvent>,
    ) -> Result<bool, broadcast::error::RecvError> {
        client_events_stream.recv().await.map(|event| match event {
            ApplicationEvent::ClientConnected => true,
            ApplicationEvent::ClientDisconnected {
                active_clients_number,
            } => active_clients_number > 0,
        })
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    use tokio::sync::watch;

    use super::*;

    const TIMEOUT: Duration = Duration::from_millis(10);

    fn init() -> (
        broadcast::Sender<TaskManagerEvent>,
        broadcast::Sender<ApplicationEvent>,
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

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shutdown_is_not_called_when_task_is_running() {
        let (task_events_sender, _application_events_sender, shutdown_timer, shutdown_call_counter) =
            init();
        task_events_sender
            .send(TaskManagerEvent::TaskCreated)
            .unwrap();
        let handle = shutdown_timer.run();
        let (notify_finished, handle_finished) = watch::channel(false);
        tokio::spawn(async move {
            handle.await.unwrap();
            notify_finished.send(true).unwrap();
        });

        tokio::time::sleep(TIMEOUT * 2).await;
        assert!(!handle_finished.has_changed().unwrap());
        assert_eq!(shutdown_call_counter.load(Ordering::Relaxed), 0);

        task_events_sender
            .send(TaskManagerEvent::TaskCreated)
            .unwrap();
        task_events_sender
            .send(TaskManagerEvent::TaskFinished {
                running_tasks_number: 1,
            })
            .unwrap();

        tokio::time::sleep(TIMEOUT * 2).await;
        assert!(!handle_finished.has_changed().unwrap());
        assert_eq!(shutdown_call_counter.load(Ordering::Relaxed), 0);
    }
    // shutdown_is_called_when 0 sent
    // shutdown_is_called_when one of channels was dropped
}
