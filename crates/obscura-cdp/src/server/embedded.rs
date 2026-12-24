//! CDP without a listener: the same processor as `serve`, fed by channels.

use std::sync::mpsc as std_mpsc;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{mpsc, oneshot, Notify};

use super::{cdp_processor, fast_path_response, CdpMessage, ServerMessage, CDP_CONN_STACK_BYTES};

#[derive(Default)]
pub struct Options {
    pub proxy: Option<String>,
    pub stealth: bool,
    pub user_agent: Option<String>,
    pub storage_dir: Option<std::path::PathBuf>,
    pub allow_private_network: bool,
    pub allow_file_access: bool,
    pub platform: obscura_net::StealthPlatform,
}

pub struct Session {
    message_tx: Option<mpsc::UnboundedSender<ServerMessage>>,
    reply_tx: mpsc::UnboundedSender<String>,
    reply_rx: std_mpsc::Receiver<String>,
    stop_tx: Option<oneshot::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
    thread_id: std::thread::ThreadId,
    routes: crate::dispatch::InterruptRoutes,
    user_agent: String,
}

impl Session {
    pub fn new(options: Options) -> anyhow::Result<Self> {
        let mut context = obscura_browser::BrowserContext::with_storage_and_network(
            "default".to_string(),
            options.proxy,
            options.stealth,
            options.user_agent,
            options.storage_dir,
            options.allow_private_network,
        );
        context.set_allow_file_access(options.allow_file_access);
        context.stealth_platform = options.platform;
        let context = Arc::new(context);
        let user_agent = crate::domains::browser::user_agent(&context).to_string();

        let (message_tx, message_rx) = mpsc::unbounded_channel();
        let (reply_tx, mut async_rx) = mpsc::unbounded_channel::<String>();
        let (sync_tx, reply_rx) = std_mpsc::channel();
        let (stop_tx, stop_rx) = oneshot::channel::<()>();
        let routes = crate::dispatch::InterruptRoutes::default();
        let processor_routes = routes.clone();

        let thread = std::thread::Builder::new()
            .name("obscura-cdp-embedded".into())
            .stack_size(CDP_CONN_STACK_BYTES)
            .spawn(move || {
                obscura_js::runtime::retain_read_only_heap();
                let runtime = match tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    Ok(runtime) => runtime,
                    Err(error) => {
                        tracing::error!("embedded runtime build failed: {error}");
                        return;
                    }
                };
                let persisted = context.clone();
                let local = tokio::task::LocalSet::new();
                local.block_on(&runtime, async move {
                    let shutdown = Arc::new(Notify::new());
                    let processor =
                        cdp_processor(message_rx, context, shutdown, processor_routes);
                    tokio::select! {
                        _ = processor => {}
                        _ = stop_rx => {}
                    }
                });
                drop(local);
                drop(runtime);
                persisted.save_storage();
            })?;

        std::thread::spawn(move || {
            while let Some(reply) = async_rx.blocking_recv() {
                if sync_tx.send(reply).is_err() {
                    break;
                }
            }
        });

        let _ = message_tx.send(ServerMessage::NewConnection {
            reply_tx: reply_tx.clone(),
        });

        Ok(Session {
            message_tx: Some(message_tx),
            reply_tx,
            reply_rx,
            stop_tx: Some(stop_tx),
            thread_id: thread.thread().id(),
            thread: Some(thread),
            routes,
            user_agent,
        })
    }

    /// Queue one raw CDP request
    pub fn send(&self, text: String) -> anyhow::Result<()> {
        if let Some((response, _)) =
            fast_path_response(&text, &self.routes, self.thread_id, &self.user_agent)
        {
            let _ = self.reply_tx.send(response);
            return Ok(());
        }
        self.message_tx
            .as_ref()
            .and_then(|tx| {
                tx.send(ServerMessage::Cdp(CdpMessage {
                    text,
                    reply_tx: self.reply_tx.clone(),
                }))
                .ok()
            })
            .ok_or_else(|| anyhow::anyhow!("CDP processor has stopped"))
    }

    /// Next raw response or event, `None` on timeout
    pub fn recv(&self, timeout: Duration) -> Option<String> {
        loop {
            let message = self.reply_rx.recv_timeout(timeout).ok()?;
            if !message.is_empty() && !message.contains("\"__init\"") {
                return Some(message);
            }
        }
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.message_tx.take();
        if let Some(stop) = self.stop_tx.take() {
            let _ = stop.send(());
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}
