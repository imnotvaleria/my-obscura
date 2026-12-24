//! `obscura lua`: the `cdp` table for scripts.

use std::cell::RefCell;
use std::collections::{HashMap, VecDeque};
use std::path::Path;
use std::rc::Rc;
use std::time::{Duration, Instant};

use mlua::{Function, Lua, LuaSerdeExt, SerializeOptions, Table, Value};
use obscura_cdp::server::embedded::{Options, Session};
use serde_json::{json, Value as Json};

const EVENT_BACKLOG: usize = 1024;
const DEFAULT_TIMEOUT: f64 = 60.0;

const PRELUDE: &str = r#"
local Page = {}
Page.__index = Page

function Page:send(method, params, timeout)
    return cdp.send(method, params, self.session, timeout)
end

function Page:navigate(url, timeout)
    cdp.discard("Page.loadEventFired", self.session)
    local result = self:send("Page.navigate", { url = url }, timeout)
    if result.errorText then error(result.errorText, 2) end
    cdp.wait("Page.loadEventFired", timeout, self.session)
    return result
end

function Page:eval(expression, timeout)
    local reply = self:send("Runtime.evaluate", {
        expression = expression, returnByValue = true, awaitPromise = true,
    }, timeout)
    local failure = reply.exceptionDetails
    if failure then
        error(failure.exception and failure.exception.description or failure.text, 2)
    end
    return reply.result.value
end

function Page:close()
    cdp.send("Target.closeTarget", { targetId = self.target })
end

function cdp.new_page(url)
    local target = cdp.send("Target.createTarget", { url = "about:blank" }).targetId
    local session = cdp.send("Target.attachToTarget",
        { targetId = target, flatten = true }).sessionId
    local page = setmetatable({ target = target, session = session }, Page)
    page:send("Page.enable")
    if url then page:navigate(url) end
    return page
end
"#;

struct Event {
    method: String,
    session: Option<String>,
    params: Json,
}

struct Client {
    session: Session,
    next_id: RefCell<u64>,
    replies: RefCell<HashMap<u64, Json>>,
    events: RefCell<VecDeque<Event>>,
    handlers: RefCell<HashMap<String, Vec<Function>>>,
}

fn to_lua(lua: &Lua, value: &Json) -> mlua::Result<Value> {
    let options = SerializeOptions::new()
        .serialize_none_to_null(false)
        .serialize_unit_to_null(false);
    lua.to_value_with(value, options)
}

fn deadline(timeout: Option<f64>) -> mlua::Result<Instant> {
    let seconds = timeout.unwrap_or(DEFAULT_TIMEOUT);
    Duration::try_from_secs_f64(seconds)
        .ok()
        .and_then(|duration| Instant::now().checked_add(duration))
        .ok_or_else(|| mlua::Error::runtime("invalid timeout"))
}

impl Client {
    /// Read one message, run event handlers. False once `until` has passed
    fn pump(&self, lua: &Lua, until: Instant) -> mlua::Result<bool> {
        let left = until.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Ok(false);
        }
        let Some(text) = self.session.recv(left) else {
            return Ok(false);
        };
        let mut message: Json = serde_json::from_str(&text).map_err(mlua::Error::external)?;
        if let Some(id) = message.get("id").and_then(Json::as_u64) {
            self.replies.borrow_mut().insert(id, message);
            return Ok(true);
        }
        let method = message["method"].as_str().unwrap_or_default().to_string();
        let session = message["sessionId"].as_str().map(str::to_string);
        let params = message["params"].take();
        // no borrow may be held while a handler runs, it can call cdp.send
        let handlers = self.handlers.borrow().get(&method).cloned().unwrap_or_default();
        for handler in &handlers {
            handler.call::<()>((to_lua(lua, &params)?, session.clone()))?;
        }
        let mut events = self.events.borrow_mut();
        if events.len() == EVENT_BACKLOG {
            events.pop_front();
        }
        events.push_back(Event { method, session, params });
        Ok(true)
    }

    fn call(
        &self,
        lua: &Lua,
        method: String,
        params: Json,
        session: Option<String>,
        timeout: Option<f64>,
    ) -> mlua::Result<Value> {
        let id = {
            let mut next = self.next_id.borrow_mut();
            *next += 1;
            *next
        };
        let mut request = json!({ "id": id, "method": method, "params": params });
        if let Some(session) = session {
            request["sessionId"] = Json::String(session);
        }
        let until = deadline(timeout)?;
        self.session.send(request.to_string()).map_err(mlua::Error::external)?;
        loop {
            let reply = self.replies.borrow_mut().remove(&id);
            if let Some(reply) = reply {
                if let Some(error) = reply.get("error") {
                    return Err(mlua::Error::runtime(format!(
                        "{method}: {}",
                        error["message"].as_str().unwrap_or("CDP error")
                    )));
                }
                return to_lua(lua, &reply["result"]);
            }
            if !self.pump(lua, until)? {
                return Err(mlua::Error::runtime(format!("{method}: timed out")));
            }
        }
    }

    fn take_event(&self, method: &str, session: Option<&str>) -> Option<Event> {
        let mut events = self.events.borrow_mut();
        let index = events.iter().position(|event| {
            event.method == method
                && session.is_none_or(|s| event.session.as_deref() == Some(s))
        })?;
        events.remove(index)
    }
}

fn install(lua: &Lua, client: Rc<Client>) -> mlua::Result<()> {
    let cdp: Table = lua.create_table()?;

    let c = client.clone();
    cdp.set(
        "send",
        lua.create_function(
            move |lua, (method, params, session, timeout): (String, Value, Option<String>, Option<f64>)| {
                let params = match params {
                    Value::Nil => json!({}),
                    value => lua.from_value(value)?,
                };
                c.call(lua, method, params, session, timeout)
            },
        )?,
    )?;

    let c = client.clone();
    cdp.set(
        "on",
        lua.create_function(move |_, (method, handler): (String, Function)| {
            c.handlers.borrow_mut().entry(method).or_default().push(handler);
            Ok(())
        })?,
    )?;

    let c = client.clone();
    cdp.set(
        "wait",
        lua.create_function(
            move |lua, (method, timeout, session): (String, Option<f64>, Option<String>)| {
                let until = deadline(timeout)?;
                loop {
                    if let Some(event) = c.take_event(&method, session.as_deref()) {
                        return Ok((to_lua(lua, &event.params)?, event.session));
                    }
                    if !c.pump(lua, until)? {
                        return Err(mlua::Error::runtime(format!("{method}: timed out")));
                    }
                }
            },
        )?,
    )?;

    let c = client.clone();
    cdp.set(
        "poll",
        lua.create_function(move |lua, seconds: f64| {
            let until = deadline(Some(seconds))?;
            while c.pump(lua, until)? {}
            Ok(())
        })?,
    )?;

    let c = client;
    cdp.set(
        "discard",
        lua.create_function(move |_, (method, session): (String, Option<String>)| {
            while c.take_event(&method, session.as_deref()).is_some() {}
            Ok(())
        })?,
    )?;

    cdp.set(
        "set_host",
        lua.create_function(|_, (host, ip): (String, Option<String>)| {
            // same normalisation as URL parsing (lowercase, punycode)
            let name = match url::Host::parse(&host) {
                Ok(url::Host::Domain(name)) => name,
                _ => return Err(mlua::Error::runtime(format!("invalid host name: {host}"))),
            };
            let ip = ip
                .map(|ip| {
                    ip.parse::<std::net::IpAddr>()
                        .map_err(|_| mlua::Error::runtime(format!("invalid IP address: {ip}")))
                })
                .transpose()?;
            obscura_net::set_host_override(&name, ip);
            Ok(())
        })?,
    )?;

    cdp.set(
        "array",
        lua.create_function(|lua, table: Option<Table>| {
            let table = match table {
                Some(table) => table,
                None => lua.create_table()?,
            };
            table.set_metatable(Some(lua.array_metatable()))?;
            Ok(table)
        })?,
    )?;

    lua.globals().set("cdp", cdp)?;
    lua.load(PRELUDE).set_name("=prelude").exec()
}

pub fn run(script: &Path, args: &[String], options: Options) -> anyhow::Result<()> {
    let source = std::fs::read(script)
        .map_err(|error| anyhow::anyhow!("cannot read {}: {error}", script.display()))?;
    let client = Rc::new(Client {
        session: Session::new(options)?,
        next_id: RefCell::new(0),
        replies: RefCell::default(),
        events: RefCell::default(),
        handlers: RefCell::default(),
    });
    let lua = Lua::new();
    // mlua errors are not Send, so they are flattened to text here
    let run = || -> mlua::Result<()> {
        lua.globals().set("arg", lua.create_sequence_from(args.iter().cloned())?)?;
        install(&lua, client)?;
        lua.load(source.as_slice())
            .set_name(format!("@{}", script.display()))
            .exec()
    };
    run().map_err(|error| anyhow::anyhow!("{error}"))
}
