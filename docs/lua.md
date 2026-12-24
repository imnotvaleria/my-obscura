# Lua scripting

`obscura lua script.lua [args...]` runs CDP in-process. No port is opened.

| Call | Meaning |
|---|---|
| `cdp.send(method, params?, session?, timeout?)` | returns `result`, raises on error |
| `cdp.on(method, fn(params, session))` | handler, runs while `send` / `wait` / `poll` is active |
| `cdp.wait(method, timeout?, session?)` | returns `params, session` |
| `cdp.poll(seconds)` | process events |
| `cdp.discard(method, session?)` | drop queued events |
| `cdp.array(t?)` | mark a table as a JSON array, needed when empty |
| `cdp.new_page(url?)` | page with `send`, `navigate`, `eval`, `close` |

Timeouts are in seconds, 60 by default. See `examples/basic.lua`.

# WebSocket headers and proxy

Off by default. Enable with `--allow-websocket-options` or `OBSCURA_WS_OPTIONS=1`.
Every script on every loaded page can then use them.

```js
new WebSocket(url, protocols, { headers: { 'X-Token': 'a' }, proxy: 'socks5://host:1080' });
new WebSocket(url, { headers: {}, proxy: 'http://host:8080', protocols: 'chat' });
```

Without `proxy`, the socket uses `--proxy`. Overriding `Origin` omits cookies.
