mod cli_options;
mod error;
mod handler;
mod logger;
mod session;
mod shutdown_handler;
mod shutdown_timer;
mod subscriber;
mod subscription_registry;

pub use cli_options::CliOptions;
pub use error::ApplicationError;
pub use logger::setup_logger;
pub use shutdown_handler::{Armed, ShutdownHandler, ShutdownTrigger, ShuttingDown};

use std::{
    sync::{Arc, atomic::AtomicBool},
    time::Duration,
};

use anyhow::Result;
use rustix::{path::Arg, process::Signal};
use tokio::{sync::broadcast, task::JoinSet};
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, info, info_span, warn};

use crate::{
    tasks::TaskManager,
    transport::UnixSocketServer,
    utils::tracker::{PanicHandler, WrappedTaskTracker},
};
use session::Session;

pub const KILL_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Debug, Clone)]
pub enum ApplicationEvent {
    ClientConnected,
    ClientDisconnected { active_clients_number: usize },
}

#[derive(Debug)]
pub struct Application {
    root_cancellation: CancellationToken,
    accepting_cancellation: CancellationToken,
    server: UnixSocketServer,
    task_manager: Arc<TaskManager>,
    shutdown_complete: AtomicBool,
    graceful_period: Duration,
    shutdown_trigger: ShutdownTrigger,
    session_jobs: Arc<WrappedTaskTracker>,
    events_stream: broadcast::Sender<ApplicationEvent>,
}

impl Application {
    pub fn new(cli_args: CliOptions, shutdown_trigger: ShutdownTrigger) -> Result<Arc<Self>> {
        info!(
            "Opening unix socket: {}",
            &cli_args
                .unix_socket_path
                .as_str()
                .unwrap_or("<not displayable>")
        );
        let server = UnixSocketServer::new_unix_socket(&cli_args.unix_socket_path)?;
        let root_cancellation = CancellationToken::new();
        let accepting_cancellation = root_cancellation.child_token();
        const EVENTS_STREAM_CHANNEL_CAPACITY: usize = 10;
        let (events_stream, _) = broadcast::channel(EVENTS_STREAM_CHANNEL_CAPACITY);
        Ok(Self {
            root_cancellation,
            accepting_cancellation,
            server,
            task_manager: TaskManager::new(cli_args.process_buffer_size),
            shutdown_complete: AtomicBool::new(false),
            graceful_period: Duration::from_secs(cli_args.graceful_period),
            shutdown_trigger,
            session_jobs: Arc::new(WrappedTaskTracker::new(PanicHandler::new_aborting())),
            events_stream,
        }
        .into())
    }

    pub async fn run(self: &Arc<Self>) {
        info!("Listening for incoming connection");
        let mut client_id = 0_usize;
        while let Some(connection) = self
            .accepting_cancellation
            .run_until_cancelled(self.server.wait_for_connection())
            .await
        {
            let accepted_connection = match connection {
                Ok(c) => c,
                Err(e) => {
                    warn!("Error accepting unix socket connection: {e}");
                    continue;
                }
            };
            let spawn_result = self.session_jobs.spawn({
                let span = info_span!("client", client_id);
                self.send_event(ApplicationEvent::ClientConnected);
                let cancellation_token = self.root_cancellation.child_token();
                let task_manager = self.task_manager.clone();
                let shutdown_trigger = self.shutdown_trigger.clone();
                let this = self.clone();
                async move {
                    info!("Client connected");
                    let session = Session::new(
                        cancellation_token,
                        accepted_connection,
                        task_manager,
                        shutdown_trigger,
                    );
                    session.run().await;
                    info!("Connection closed");
                    let running_jobs = this.session_jobs.len();
                    assert!(running_jobs >= 1, "At least current job is running");
                    this.send_event(ApplicationEvent::ClientDisconnected {
                        active_clients_number: running_jobs - 1,
                    });
                }
                .instrument(span)
            });
            if spawn_result.is_err() {
                warn!(
                    "Failed to spawn a session for new connection. Maybe tasksd is shutting down?"
                );
            }
            client_id += 1;
        }
    }

    pub async fn shutdown(&self) {
        if self
            .shutdown_complete
            .compare_exchange(
                false,
                true,
                std::sync::atomic::Ordering::Relaxed,
                std::sync::atomic::Ordering::Relaxed,
            )
            .is_err()
        {
            return;
        }

        self.accepting_cancellation.cancel();

        info!("Shutdown, sending SIGTERM to all running tasks");

        self.task_manager.send_signal_to_all_tasks(Signal::TERM);

        let mut parallel_jobs = JoinSet::new();
        #[derive(Debug)]
        enum Event {
            Timeout,
            Finish,
        }
        let graceful_period = self.graceful_period;
        parallel_jobs.spawn({
            let task_manager = self.task_manager.clone();
            async move {
                tokio::time::sleep(graceful_period).await;
                warn!("Some tasks are still running after graceful period {graceful_period:?}. Sending SIGKILL");
                task_manager.send_signal_to_all_tasks(Signal::KILL);
                tokio::time::sleep(KILL_TIMEOUT).await;
                Event::Timeout
            }
        });
        parallel_jobs.spawn({
            // TODO: this order means running session could spawn a new task
            let task_manager = self.task_manager.clone();
            let root_cancellation = self.root_cancellation.clone();
            let session_jobs = self.session_jobs.clone();
            async move {
                task_manager.join().await;
                root_cancellation.cancel();
                session_jobs.join().await;
                Event::Finish
            }
        });
        match parallel_jobs.join_next().await.unwrap() {
            Ok(Event::Finish) => {}
            Ok(Event::Timeout) => {
                warn!(
                    "Some tasks are still not completed after {:?} and SIGKILL",
                    graceful_period
                );
            }
            Err(e) => {
                warn!("Error joining shutdown jobs: {e}");
            }
        }
    }

    fn send_event(&self, event: ApplicationEvent) {
        let send_result = self.events_stream.send(event);
        if let Err(e) = send_result {
            warn!("Error sending application event: {e}");
        }
    }
}

impl Drop for Application {
    fn drop(&mut self) {
        if std::thread::panicking() {
            return;
        }
        assert!(
            self.shutdown_complete
                .load(std::sync::atomic::Ordering::Relaxed),
            "Application is dropped without calling shutdown()"
        );
    }
}
