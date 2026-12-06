use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

use anyhow::Result;
use tasksd::application::{Application, Armed, CliOptions, ShutdownHandler, ShutdownTrigger};
use tempfile::TempDir;
use tokio::task::JoinHandle;

use crate::common::Client;

#[derive(Debug)]
pub struct TestContext {
    _tmp_dir: TempDir,
    socket_path: PathBuf,
    shutdown_handler: Option<ShutdownHandler<Armed>>,
    app: Arc<Application>,
}

impl TestContext {
    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }

    pub fn app(&self) -> Arc<Application> {
        self.app.clone()
    }

    pub fn spawn_app_run(&self) -> JoinHandle<()> {
        let app = self.app();
        tokio::spawn(async move {
            app.run().await;
        })
    }

    pub async fn shutdown(&self) {
        self.app.shutdown().await;
    }

    pub fn spawn_shutdown_watcher(&mut self) -> JoinHandle<()> {
        let shutdown_handler = self.shutdown_handler.take().expect("no shutdown handler");
        let app = self.app();
        tokio::spawn(async move {
            shutdown_handler.wait_for_shutdown().await;
            app.shutdown().await;
        })
    }

    pub async fn make_client(&self) -> Client {
        Client::connect(&self.socket_path()).await.unwrap()
    }
}

pub struct TestContextBuilder {
    cli_args: CliOptions,
    real_shutdown_handler: bool,
}

impl TestContextBuilder {
    pub fn new() -> Self {
        let cli_args = CliOptions {
            thread_number: 1,
            process_buffer_size: 100,
            unix_socket_path: Default::default(),
            graceful_period: 1,
            quiet: false,
            log_file: None,
            shutdown_period: None,
        };
        Self {
            cli_args,
            real_shutdown_handler: false,
        }
    }

    pub fn adjust_cli_args<F: FnOnce(&mut CliOptions)>(mut self, f: F) -> Self {
        f(&mut self.cli_args);
        self
    }

    pub fn with_real_shutdown_handler(mut self) -> Self {
        self.real_shutdown_handler = true;
        self
    }

    pub fn build(mut self) -> Result<TestContext> {
        let tmp_dir = tempfile::tempdir().unwrap();
        let mut socket_path = tmp_dir.path().join("t.sock");
        if self.cli_args.unix_socket_path == PathBuf::default() {
            self.cli_args.unix_socket_path = socket_path.clone();
        } else {
            socket_path = self.cli_args.unix_socket_path.clone();
        }
        let shutdown_handler = if self.real_shutdown_handler {
            Some(ShutdownHandler::default())
        } else {
            None
        };

        let app = Arc::new(Application::new(
            self.cli_args,
            shutdown_handler
                .as_ref()
                .map_or_else(ShutdownTrigger::new_fake, |s| s.trigger()),
        )?);
        Ok(TestContext {
            _tmp_dir: tmp_dir,
            socket_path,
            app,
            shutdown_handler,
        })
    }
}

impl Default for TestContextBuilder {
    fn default() -> Self {
        Self::new()
    }
}
