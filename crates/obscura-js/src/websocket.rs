//! Real sockets for the page's `WebSocket`. The handshake goes through a
//! `reqwest` upgrade so that proxy, TLS and DNS SSRF policy match `fetch()`.

use std::borrow::Cow;
use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;
use std::sync::Arc;

use deno_core::{op2, AsyncRefCell, CancelHandle, CancelTryFuture, OpState, RcRef, Resource, ResourceId};
use deno_error::JsErrorBox;
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use tokio_tungstenite::tungstenite::handshake::{client::generate_key, derive_accept_key};
use tokio_tungstenite::tungstenite::protocol::{frame::coding::CloseCode, CloseFrame, Role};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;

use crate::ops::SharedState;

type Stream = WebSocketStream<reqwest::Upgraded>;

/// Headers the handshake owns, a caller may not replace them
const RESERVED_HEADERS: [&str; 6] = [
    "host", "connection", "upgrade", "content-length", "transfer-encoding", "te",
];

struct WebSocketResource {
    sink: AsyncRefCell<SplitSink<Stream, Message>>,
    stream: AsyncRefCell<SplitStream<Stream>>,
    cancel: CancelHandle,
}

impl Resource for WebSocketResource {
    fn name(&self) -> Cow<'_, str> {
        "webSocket".into()
    }

    fn close(self: Rc<Self>) {
        self.cancel.cancel();
    }
}

#[derive(serde::Deserialize, Default)]
struct PageOptions {
    #[serde(default)]
    headers: HashMap<String, String>,
    proxy: Option<String>,
}

#[derive(serde::Serialize)]
pub struct Connected {
    rid: ResourceId,
    protocol: String,
}

#[derive(serde::Serialize, Default)]
pub struct Event {
    kind: &'static str,
    text: Option<String>,
    binary: Option<Vec<u8>>,
    code: u16,
    reason: String,
}

/// Page scripts may pass `headers` / `proxy` only when the operator opts in
fn page_options_allowed() -> bool {
    std::env::var("OBSCURA_WS_OPTIONS").is_ok_and(|value| value == "1")
}

fn failed(error: impl std::fmt::Display) -> JsErrorBox {
    JsErrorBox::generic(format!("WebSocket: {error}"))
}

fn check_ip(url: &url::Url, allow_private: bool) -> Result<(), JsErrorBox> {
    if allow_private || obscura_net::env_allows_private_network() {
        return Ok(());
    }
    // domains are checked again after resolution by the dns resolver
    let forbidden = match url.host() {
        Some(url::Host::Ipv4(ip)) => obscura_net::is_forbidden_ip(ip.into()),
        Some(url::Host::Ipv6(ip)) => obscura_net::is_forbidden_ip(ip.into()),
        Some(url::Host::Domain(name)) => {
            let name = name.trim_end_matches('.').to_ascii_lowercase();
            // socks5:// urls are not normalised to Host::Ipv4 by `url`
            name == "localhost"
                || name.ends_with(".localhost")
                || name
                    .trim_matches(|c| c == '[' || c == ']')
                    .parse()
                    .is_ok_and(obscura_net::is_forbidden_ip)
        }
        None => true,
    };
    if forbidden {
        return Err(failed("private or internal address is not allowed"));
    }
    Ok(())
}

#[op2]
#[serde]
pub async fn op_ws_connect(
    state: Rc<RefCell<OpState>>,
    #[string] url: String,
    #[string] protocols: String,
    #[string] options_json: String,
) -> Result<Connected, JsErrorBox> {
    // the op is polled eagerly, without a reactor reqwest would panic in V8
    tokio::runtime::Handle::try_current().map_err(failed)?;
    let (jar, http_client, page_url, opaque, blocked) = {
        let state = state.borrow();
        let shared = state.borrow::<SharedState>().borrow();
        let blocked = shared.blocked_urls.iter().any(|pattern| {
            pattern == "*" || url.contains(pattern) || crate::ops::glob_match(pattern, &url)
        });
        (
            shared.cookie_jar.clone(),
            shared.http_client.clone(),
            shared.url.clone(),
            shared.sandbox_opaque_origin,
            blocked,
        )
    };
    if blocked {
        return Err(failed("blocked URL"));
    }

    let mut target = url::Url::parse(&url).map_err(failed)?;
    let scheme = match target.scheme() {
        "ws" => "http",
        "wss" => "https",
        _ => return Err(failed("only ws and wss are supported")),
    };
    target.set_scheme(scheme).map_err(|_| failed("invalid URL"))?;

    let allow_private = http_client.as_ref().is_some_and(|c| c.allow_private_network);
    check_ip(&target, allow_private)?;

    let options: PageOptions = if page_options_allowed() && !options_json.is_empty() {
        serde_json::from_str(&options_json).map_err(failed)?
    } else {
        PageOptions::default()
    };
    if let Some(proxy) = &options.proxy {
        check_ip(&url::Url::parse(proxy).map_err(failed)?, allow_private)?;
    }
    let proxy = options
        .proxy
        .clone()
        .or_else(|| http_client.as_ref().and_then(|c| c.proxy_url().map(str::to_string)));

    // one client per socket: the upgraded io belongs to this thread's runtime
    let mut builder = reqwest::Client::builder()
        .http1_only()
        .redirect(reqwest::redirect::Policy::none())
        .danger_accept_invalid_certs(obscura_net::env_ignores_cert_errors())
        .dns_resolver(Arc::new(obscura_net::SsrfGuardResolver::new(allow_private)));
    if let Some(proxy) = &proxy {
        builder = builder.proxy(obscura_net::reqwest_proxy(proxy).map_err(failed)?);
    }
    let client = builder.build().map_err(failed)?;

    let mut headers = reqwest::header::HeaderMap::new();
    let mut insert = |name: &str, value: &str| -> Result<(), JsErrorBox> {
        let name = reqwest::header::HeaderName::from_bytes(name.as_bytes()).map_err(failed)?;
        let value = reqwest::header::HeaderValue::from_str(value).map_err(failed)?;
        headers.insert(name, value);
        Ok(())
    };

    let page = url::Url::parse(&page_url).ok();
    let origin = match &page {
        Some(page) if !opaque => page.origin().ascii_serialization(),
        _ => "null".to_string(),
    };
    insert("origin", &origin)?;

    if let Some(client) = &http_client {
        insert("user-agent", &client.user_agent.read().await)?;
        insert("accept-language", &client.accept_language.read().await)?;
        for (name, value) in client.extra_headers.read().await.iter() {
            insert(name, value)?;
        }
    }

    let overrides_origin = options.headers.keys().any(|k| k.eq_ignore_ascii_case("origin"));
    // a forged origin must not carry the page's ambient credentials
    if let (Some(jar), false, false) = (&jar, overrides_origin, opaque) {
        let same_site = page.as_ref().is_some_and(|page| obscura_net::same_site(page, &target));
        let cookie = if same_site {
            jar.get_cookie_header_same_site(&target)
        } else {
            jar.get_cookie_header_in_context(&target, obscura_net::SameSiteContext::CrossSite)
        };
        if !cookie.is_empty() {
            insert("cookie", &cookie)?;
        }
    }

    for (name, value) in &options.headers {
        let lower = name.to_ascii_lowercase();
        if RESERVED_HEADERS.contains(&lower.as_str()) || lower.starts_with("sec-websocket-") {
            return Err(failed(format!("header {name} is reserved")));
        }
        insert(name, value)?;
    }

    let key = generate_key();
    insert("connection", "Upgrade")?;
    insert("upgrade", "websocket")?;
    insert("sec-websocket-version", "13")?;
    insert("sec-websocket-key", &key)?;
    if !protocols.is_empty() {
        insert("sec-websocket-protocol", &protocols)?;
    }

    let timeout = std::time::Duration::from_secs(30);
    let handshake = async {
        let response = client.get(target.clone()).headers(headers).send().await.map_err(failed)?;
        if response.status() != reqwest::StatusCode::SWITCHING_PROTOCOLS {
            return Err(failed(format!("handshake status {}", response.status())));
        }
        let header = |name: &str| {
            response.headers().get(name).and_then(|v| v.to_str().ok()).map(str::to_string)
        };
        if header("sec-websocket-accept") != Some(derive_accept_key(key.as_bytes())) {
            return Err(failed("bad Sec-WebSocket-Accept"));
        }
        let protocol = header("sec-websocket-protocol").unwrap_or_default();
        if !protocol.is_empty() && !protocols.split(", ").any(|p| p == protocol) {
            return Err(failed("server chose an unrequested protocol"));
        }
        if let Some(jar) = &jar {
            if !overrides_origin && !opaque {
                for value in response.headers().get_all("set-cookie") {
                    if let Ok(value) = value.to_str() {
                        jar.set_cookie(value, &target);
                    }
                }
            }
        }
        let upgraded = response.upgrade().await.map_err(failed)?;
        Ok((upgraded, protocol))
    };
    let (upgraded, protocol) = tokio::time::timeout(timeout, handshake)
        .await
        .map_err(|_| failed("handshake timed out"))??;

    let socket = WebSocketStream::from_raw_socket(upgraded, Role::Client, None).await;
    let (sink, stream) = socket.split();
    let rid = state.borrow_mut().resource_table.add(WebSocketResource {
        sink: AsyncRefCell::new(sink),
        stream: AsyncRefCell::new(stream),
        cancel: CancelHandle::new(),
    });
    Ok(Connected { rid, protocol })
}

fn resource(
    state: &Rc<RefCell<OpState>>,
    rid: ResourceId,
) -> Result<Rc<WebSocketResource>, JsErrorBox> {
    state.borrow().resource_table.get::<WebSocketResource>(rid).map_err(failed)
}

async fn send(
    state: Rc<RefCell<OpState>>,
    rid: ResourceId,
    message: Message,
) -> Result<(), JsErrorBox> {
    let socket = resource(&state, rid)?;
    let mut sink = RcRef::map(&socket, |s| &s.sink).borrow_mut().await;
    sink.send(message).await.map_err(failed)
}

#[op2]
pub async fn op_ws_send_text(
    state: Rc<RefCell<OpState>>,
    #[smi] rid: ResourceId,
    #[string] text: String,
) -> Result<(), JsErrorBox> {
    send(state, rid, Message::Text(text.into())).await
}

#[op2]
pub async fn op_ws_send_binary(
    state: Rc<RefCell<OpState>>,
    #[smi] rid: ResourceId,
    #[buffer(copy)] data: Vec<u8>,
) -> Result<(), JsErrorBox> {
    send(state, rid, Message::Binary(data.into())).await
}

#[op2]
pub async fn op_ws_close(
    state: Rc<RefCell<OpState>>,
    #[smi] rid: ResourceId,
    #[smi] code: u16,
    #[string] reason: String,
) -> Result<(), JsErrorBox> {
    let frame = (code != 0).then(|| CloseFrame {
        code: CloseCode::from(code),
        reason: reason.into(),
    });
    send(state, rid, Message::Close(frame)).await
}

/// Waits for the next message, a `close` event releases the resource
#[op2]
#[serde]
pub async fn op_ws_next(
    state: Rc<RefCell<OpState>>,
    #[smi] rid: ResourceId,
) -> Result<Event, JsErrorBox> {
    let socket = resource(&state, rid)?;
    let mut stream = RcRef::map(&socket, |s| &s.stream).borrow_mut().await;
    let cancel = RcRef::map(&socket, |s| &s.cancel);
    let event = loop {
        let next = async { Ok::<_, deno_core::Canceled>(stream.next().await) }
            .try_or_cancel(cancel.clone())
            .await
            .map_err(failed)?;
        match next {
            Some(Ok(Message::Text(text))) => {
                return Ok(Event { kind: "text", text: Some(text.to_string()), ..Default::default() })
            }
            Some(Ok(Message::Binary(data))) => {
                return Ok(Event { kind: "binary", binary: Some(data.to_vec()), ..Default::default() })
            }
            Some(Ok(Message::Close(frame))) => {
                // keep reading so that the close reply is flushed
                let (code, reason) = frame
                    .map(|f| (u16::from(f.code), f.reason.to_string()))
                    .unwrap_or((1005, String::new()));
                while let Some(Ok(_)) = stream.next().await {}
                break Event { kind: "close", code, reason, ..Default::default() };
            }
            Some(Ok(_)) => {}
            Some(Err(_)) | None => {
                break Event { kind: "close", code: 1006, ..Default::default() };
            }
        }
    };
    let _ = state.borrow_mut().resource_table.take_any(rid);
    Ok(event)
}
