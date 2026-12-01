package io.pulsemq.broker.gateway;

/**
 * Self-contained single-page Web Console served at GET / and GET /ui for interactive
 * topic inspection, message publishing, and real-time WebSocket / SSE streaming.
 */
public final class GatewayConsoleHtml {

    private GatewayConsoleHtml() {}

    public static final String HTML = """
            <!DOCTYPE html>
            <html lang="en">
            <head>
              <meta charset="UTF-8" />
              <meta name="viewport" content="width=device-width, initial-scale=1.0" />
              <title>PulseMQ Web Gateway Console</title>
              <style>
                :root {
                  --bg: #0f172a; --panel: #1e293b; --border: #334155;
                  --text: #f8fafc; --muted: #94a3b8; --accent: #38bdf8;
                  --ok: #34d399; --err: #f87171;
                }
                * { box-sizing: border-box; font-family: ui-sans-serif, system-ui, -apple-system, sans-serif; }
                body { margin: 0; background: var(--bg); color: var(--text); padding: 24px; }
                h1 { margin: 0 0 8px; font-size: 24px; color: var(--accent); }
                .sub { color: var(--muted); margin-bottom: 20px; font-size: 14px; }
                .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(340px, 1fr)); gap: 16px; }
                .card { background: var(--panel); border: 1px solid var(--border); border-radius: 10px; padding: 16px; }
                .card h2 { margin-top: 0; font-size: 16px; border-bottom: 1px solid var(--border); padding-bottom: 8px; }
                label { display: block; font-size: 12px; color: var(--muted); margin-top: 10px; }
                input, select, textarea { width: 100%; padding: 8px 10px; margin-top: 4px; background: #0f172a;
                  border: 1px solid var(--border); border-radius: 6px; color: var(--text); font-size: 13px; }
                button { margin-top: 12px; padding: 8px 14px; border: 0; border-radius: 6px;
                  background: var(--accent); color: #0f172a; font-weight: 600; cursor: pointer; }
                button.secondary { background: #334155; color: var(--text); margin-left: 6px; }
                pre { background: #020617; border: 1px solid var(--border); border-radius: 6px; padding: 10px;
                  max-height: 260px; overflow: auto; font-size: 12px; line-height: 1.4; }
                .pill { display: inline-block; padding: 2px 8px; border-radius: 999px; font-size: 11px; font-weight: 600; }
                .pill.ok { background: rgba(52, 211, 153, 0.15); color: var(--ok); }
              </style>
            </head>
            <body>
              <h1>PulseMQ HTTP &amp; WebSocket Gateway</h1>
              <div class="sub">Real-time REST, Server-Sent Events (SSE), and WebSocket Event Streaming Console
                <span id="wsStatus" class="pill">WS: Disconnected</span>
              </div>
              <div class="grid">
                <div class="card">
                  <h2>Topics &amp; Partitions</h2>
                  <button onclick="loadTopics()">Refresh Topics</button>
                  <label>New Topic Name</label>
                  <input id="newTopic" value="web-events" />
                  <label>Partitions</label>
                  <input id="newParts" type="number" value="1" min="1" />
                  <button onclick="createTopic()">Create Topic</button>
                  <pre id="topicsOut">Click Refresh Topics...</pre>
                </div>
                <div class="card">
                  <h2>Produce Event (REST / WebSocket)</h2>
                  <label>Topic</label>
                  <input id="prodTopic" value="web-events" />
                  <label>Partition</label>
                  <input id="prodPart" type="number" value="0" min="0" />
                  <label>Key</label>
                  <input id="prodKey" value="user-1" />
                  <label>Value</label>
                  <textarea id="prodVal" rows="2">{"event":"click","ts":1}</textarea>
                  <button onclick="produceRest()">Send via REST POST</button>
                  <button class="secondary" onclick="produceWs()">Send via WebSocket</button>
                  <pre id="prodOut"></pre>
                </div>
                <div class="card">
                  <h2>Live Stream (WebSocket / SSE)</h2>
                  <label>Topic</label>
                  <input id="subTopic" value="web-events" />
                  <label>Partition &amp; Start Offset</label>
                  <div style="display:flex; gap:8px;">
                    <input id="subPart" type="number" value="0" min="0" />
                    <input id="subOffset" type="number" value="0" min="0" />
                  </div>
                  <button onclick="connectWs()">Connect WS &amp; Subscribe</button>
                  <button class="secondary" onclick="connectSse()">Connect SSE</button>
                  <pre id="streamOut"></pre>
                </div>
              </div>
              <script>
                let ws = null, sse = null;
                function appendStream(line) {
                  const el = document.getElementById('streamOut');
                  el.textContent += line + '\\n';
                  el.scrollTop = el.scrollHeight;
                }
                async function loadTopics() {
                  const res = await fetch('/v1/topics');
                  document.getElementById('topicsOut').textContent = JSON.stringify(await res.json(), null, 2);
                }
                async function createTopic() {
                  const name = document.getElementById('newTopic').value;
                  const partitions = parseInt(document.getElementById('newParts').value, 10) || 1;
                  await fetch('/v1/topics', {
                    method: 'POST', headers: {'Content-Type': 'application/json'},
                    body: JSON.stringify({name, partitions, replicationFactor: 1})
                  });
                  loadTopics();
                }
                async function produceRest() {
                  const topic = document.getElementById('prodTopic').value;
                  const partition = parseInt(document.getElementById('prodPart').value, 10) || 0;
                  const key = document.getElementById('prodKey').value;
                  const value = document.getElementById('prodVal').value;
                  const res = await fetch(`/v1/topics/${encodeURIComponent(topic)}/records`, {
                    method: 'POST', headers: {'Content-Type': 'application/json'},
                    body: JSON.stringify({records: [{partition, key, value}]})
                  });
                  document.getElementById('prodOut').textContent = JSON.stringify(await res.json(), null, 2);
                }
                function connectWs() {
                  if (ws) ws.close();
                  const proto = location.protocol === 'https:' ? 'wss:' : 'ws:';
                  ws = new WebSocket(`${proto}//${location.host}/v1/ws`);
                  ws.onopen = () => {
                    const st = document.getElementById('wsStatus');
                    st.textContent = 'WS: Connected'; st.className = 'pill ok';
                    ws.send(JSON.stringify({
                      action: 'subscribe',
                      topic: document.getElementById('subTopic').value,
                      partition: parseInt(document.getElementById('subPart').value, 10) || 0,
                      offset: parseInt(document.getElementById('subOffset').value, 10) || 0
                    }));
                  };
                  ws.onmessage = (e) => appendStream('[WS] ' + e.data);
                  ws.onclose = () => { document.getElementById('wsStatus').textContent = 'WS: Disconnected'; };
                }
                function produceWs() {
                  if (!ws || ws.readyState !== 1) return alert('Connect WebSocket first');
                  ws.send(JSON.stringify({
                    action: 'produce', requestId: String(Date.now()),
                    topic: document.getElementById('prodTopic').value,
                    partition: parseInt(document.getElementById('prodPart').value, 10) || 0,
                    key: document.getElementById('prodKey').value,
                    value: document.getElementById('prodVal').value
                  }));
                }
                function connectSse() {
                  if (sse) sse.close();
                  const t = encodeURIComponent(document.getElementById('subTopic').value);
                  const p = parseInt(document.getElementById('subPart').value, 10) || 0;
                  const o = parseInt(document.getElementById('subOffset').value, 10) || 0;
                  sse = new EventSource(`/v1/topics/${t}/partitions/${p}/stream?offset=${o}`);
                  sse.addEventListener('record', (e) => appendStream('[SSE] ' + e.data));
                }
                loadTopics();
              </script>
            </body>
            </html>
            """;
}
