# n8n-nodes-websockets-connection

n8n community nodes for reliable WebSocket connections (Trigger + Send/Request).

## Nodes

### 1. Websockets Node (`websocketsNode`)
WebSocket trigger node with built-in Connection Registry, smart reconnection, and heartbeat monitoring.

- **Connection Registry (`connectionId`)**: Assign a custom ID (or auto-use the node ID) so `Websockets Send Node` can send messages through the live connection from any branch or workflow on the same n8n instance — without passing non-serializable socket objects in JSON.
- **Event Filtering**: Choose which lifecycle events trigger your workflow (`message`, `open`, `close`, `error`) and optionally ignore noisy messages via regex (`Ignore Message Pattern`).
- **Safe Data Parsing**: Supports `String`, `JSON` (with configurable invalid-JSON handling: fallback to string, ignore, or error), and `Binary`.
- **Smart Reconnect**: Exponential backoff with jitter (`Reconnect Base Delay`, `Reconnect Max Delay`), automatic attempt reset on open, and unlimited reconnect support (`-1`).
- **Heartbeat**: Supports both text heartbeat (`Ping Data`) and native WebSocket ping/pong frames with pong timeout watchdog.
- **Authentication (Predefined & Generic Credentials)**: Works just like n8n's HTTP Request node — select **Predefined Credential Type → HTTP Login Auth API** (from `n8n-nodes-http-login-auth`) to automatically log in and attach Bearer/Cookie/CSRF headers (with auto-refresh on reconnect!), or choose built-in **Generic Credential Type** (Header Auth, Bearer Auth, Basic Auth, Query Auth, Custom Auth).
- **Connection Options**: Query parameters, custom headers, subprotocols (`Sec-WebSocket-Protocol`), initial payload (`Init Send Data`), and `Ignore SSL Issues`.

### 2. Websockets Send Node (`websocketsSendNode`)
Send messages over an existing trigger connection or as a standalone one-shot WebSocket request.

- **Existing Connection Mode**: Target any active `Websockets Node` by `Connection ID`.
- **One-Shot Connection Mode**: Open a temporary WebSocket connection, send payload, optionally wait for a reply, then close automatically.
- **Payload Formats**: `String`, `JSON`, and `Binary`.
- **Wait for Reply**: Optional request/reply workflow with timeout, regex match filter, and optional JSON parsing.
- **Full Item Processing**: Processes all input items with `Continue On Fail` support and outputs clean JSON for downstream nodes.
