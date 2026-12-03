package io.pulsemq.broker.gateway;

/**
 * Self-contained, WCAG 2.1 AA accessible single-page Web Console served at GET / and GET /ui
 * for topic management, message publishing, live WebSocket/SSE streaming, API-key authentication,
 * and Human-in-the-Loop Consumer Lag Agent oversight.
 */
public final class GatewayConsoleHtml {

    private GatewayConsoleHtml() {}

    public static final String HTML = """
            <!DOCTYPE html>
            <html lang="en">
            <head>
              <meta charset="UTF-8" />
              <meta name="viewport" content="width=device-width, initial-scale=1.0" />
              <title>PulseMQ HTTP &amp; WebSocket Gateway</title>
              <style>
                :root {
                  --bg: #090e1a; --panel: #131c31; --border: #475569;
                  --text: #f8fafc; --muted: #cbd5e1; --accent: #38bdf8;
                  --ok-bg: #064e3b; --ok-text: #bbf7d0;
                  --err-bg: #7f1d1d; --err-text: #fecaca;
                  --focus: #facc15;
                }
                * { box-sizing: border-box; font-family: ui-sans-serif, system-ui, -apple-system, "Segoe UI", sans-serif; }
                body { margin: 0; background: var(--bg); color: var(--text); padding: 24px; line-height: 1.5; }
                .skip-link {
                  position: absolute; left: -9999px; top: 8px; z-index: 1000;
                  background: var(--focus); color: #090e1a; padding: 8px 14px;
                  border-radius: 6px; font-weight: 700; text-decoration: none;
                }
                .skip-link:focus { left: 16px; }
                :focus-visible { outline: 3px solid var(--focus); outline-offset: 2px; }
                header[role="banner"] {
                  border-bottom: 1px solid var(--border); padding-bottom: 16px; margin-bottom: 20px;
                  display: flex; flex-wrap: wrap; justify-content: space-between; align-items: flex-end; gap: 16px;
                }
                h1 { margin: 0 0 4px; font-size: 24px; color: var(--accent); }
                .sub { color: var(--muted); font-size: 14px; margin: 0; }
                .auth-bar { display: flex; align-items: flex-end; gap: 10px; flex-wrap: wrap; }
                .auth-bar label { margin-top: 0; }
                .auth-bar input { width: 240px; }
                .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(340px, 1fr)); gap: 16px; }
                .card { background: var(--panel); border: 1px solid var(--border); border-radius: 10px; padding: 16px; }
                .card h2 { margin: 0 0 10px; font-size: 16px; border-bottom: 1px solid var(--border); padding-bottom: 8px; color: var(--text); }
                label { display: block; font-size: 13px; font-weight: 600; color: var(--muted); margin-top: 10px; }
                input, select, textarea {
                  width: 100%; padding: 8px 10px; margin-top: 4px; background: #090e1a;
                  border: 1px solid var(--border); border-radius: 6px; color: var(--text); font-size: 14px;
                }
                .row-2 { display: flex; gap: 8px; }
                .row-2 > div { flex: 1; }
                button {
                  margin-top: 12px; padding: 9px 14px; border: 1px solid transparent; border-radius: 6px;
                  background: var(--accent); color: #090e1a; font-weight: 700; font-size: 13px; cursor: pointer;
                }
                button.secondary { background: #334155; color: var(--text); border-color: #64748b; margin-left: 6px; }
                button.approve { background: var(--ok-bg); color: var(--ok-text); border-color: #34d399; }
                button.reject { background: var(--err-bg); color: var(--err-text); border-color: #f87171; margin-left: 6px; }
                pre {
                  background: #020617; border: 1px solid var(--border); border-radius: 6px; padding: 10px;
                  max-height: 240px; overflow: auto; font-size: 12px; line-height: 1.45; color: var(--text);
                }
                .pill {
                  display: inline-block; padding: 4px 10px; border-radius: 999px; font-size: 12px; font-weight: 700;
                  background: #334155; color: var(--text); border: 1px solid #64748b;
                }
                .pill.ok { background: var(--ok-bg); color: var(--ok-text); border-color: #34d399; }
                .alert {
                  display: none; margin-bottom: 16px; padding: 10px 14px; border-radius: 8px;
                  background: var(--err-bg); color: var(--err-text); border: 1px solid #f87171; font-weight: 600;
                }
                .alert.visible { display: block; }
                .proposal {
                  background: #090e1a; border: 1px solid var(--border); border-radius: 8px; padding: 12px; margin-top: 10px;
                }
                .proposal-meta { font-size: 12px; color: var(--muted); margin: 4px 0 8px; }
                footer[role="contentinfo"] {
                  margin-top: 24px; padding-top: 12px; border-top: 1px solid var(--border);
                  font-size: 12px; color: var(--muted);
                }
              </style>
            </head>
            <body>
              <a href="#main-content" class="skip-link">Skip to main content</a>

              <header role="banner">
                <div>
                  <h1>PulseMQ HTTP &amp; WebSocket Gateway</h1>
                  <p class="sub">
                    REST, Server-Sent Events (SSE), WebSocket Streaming &amp; Human-in-the-Loop Agent Oversight
                    <span id="wsStatus" class="pill" role="status" aria-live="polite">WS: Disconnected</span>
                  </p>
                </div>
                <div class="auth-bar">
                  <div>
                    <label for="apiToken">Gateway API Key / Bearer Token</label>
                    <input id="apiToken" type="password" autocomplete="off" placeholder="Optional unless auth enabled" aria-describedby="authHint" />
                  </div>
                  <button type="button" class="secondary" onclick="clearError()">Dismiss Alerts</button>
                  <span id="authHint" class="sub" style="display:none">Sent as Authorization Bearer header or WebSocket token parameter</span>
                </div>
              </header>

              <div id="alertBanner" class="alert" role="alert" aria-live="assertive"></div>

              <main id="main-content" tabindex="-1">
                <div class="grid">
                  <section class="card" aria-labelledby="topics-heading">
                    <h2 id="topics-heading">Topics &amp; Partitions</h2>
                    <button type="button" onclick="loadTopics()">Refresh Topics</button>
                    <label for="newTopic">New Topic Name</label>
                    <input id="newTopic" type="text" value="web-events" />
                    <label for="newParts">Partition Count</label>
                    <input id="newParts" type="number" value="1" min="1" />
                    <button type="button" onclick="createTopic()">Create Topic</button>
                    <pre id="topicsOut" role="region" aria-label="Topic metadata output" aria-live="polite" tabindex="0">Click Refresh Topics...</pre>
                  </section>

                  <section class="card" aria-labelledby="produce-heading">
                    <h2 id="produce-heading">Produce Event (REST / WebSocket)</h2>
                    <label for="prodTopic">Target Topic</label>
                    <input id="prodTopic" type="text" value="web-events" />
                    <label for="prodPart">Partition</label>
                    <input id="prodPart" type="number" value="0" min="0" />
                    <label for="prodKey">Record Key</label>
                    <input id="prodKey" type="text" value="user-1" />
                    <label for="prodVal">Payload Value</label>
                    <textarea id="prodVal" rows="2">{"event":"click","ts":1}</textarea>
                    <div>
                      <button type="button" onclick="produceRest()">Send via REST POST</button>
                      <button type="button" class="secondary" onclick="produceWs()">Send via WebSocket</button>
                    </div>
                    <pre id="prodOut" role="region" aria-label="Produce result output" aria-live="polite" tabindex="0"></pre>
                  </section>

                  <section class="card" aria-labelledby="stream-heading">
                    <h2 id="stream-heading">Live Stream (WebSocket / SSE)</h2>
                    <label for="subTopic">Stream Topic</label>
                    <input id="subTopic" type="text" value="web-events" />
                    <div class="row-2">
                      <div>
                        <label for="subPart">Partition</label>
                        <input id="subPart" type="number" value="0" min="0" />
                      </div>
                      <div>
                        <label for="subOffset">Start Offset</label>
                        <input id="subOffset" type="number" value="0" min="0" />
                      </div>
                    </div>
                    <div>
                      <button type="button" onclick="connectWs()" aria-pressed="false" id="wsBtn">Connect WS &amp; Subscribe</button>
                      <button type="button" class="secondary" onclick="connectSse()" id="sseBtn">Connect SSE</button>
                      <button type="button" class="secondary" onclick="disconnectStreams()">Disconnect</button>
                    </div>
                    <pre id="streamOut" role="log" aria-label="Live streaming events" aria-live="polite" aria-atomic="false" tabindex="0"></pre>
                  </section>

                  <section class="card" aria-labelledby="agent-heading">
                    <h2 id="agent-heading">Lag Advisor Agent (Human Oversight)</h2>
                    <p class="sub">Agent detects consumer group lag and proposes offset fast-forward remediations for explicit operator approval.</p>
                    <div>
                      <button type="button" onclick="scanAgent()">Scan Consumer Lag</button>
                      <button type="button" class="secondary" onclick="loadProposals()">Refresh Proposals</button>
                    </div>
                    <div id="proposalsList" role="region" aria-label="Agent remediation proposals" aria-live="polite">
                      <p class="proposal-meta">No proposals loaded yet.</p>
                    </div>
                  </section>
                </div>
              </main>

              <footer role="contentinfo">
                Keyboard controls: Use Tab / Shift+Tab to move across controls, Enter or Space to trigger actions, and Escape to disconnect streams or dismiss alerts.
              </footer>

              <script>
                let ws = null, sse = null;
                function showError(msg) {
                  const el = document.getElementById('alertBanner');
                  el.textContent = msg;
                  el.className = 'alert visible';
                }
                function clearError() {
                  const el = document.getElementById('alertBanner');
                  el.textContent = '';
                  el.className = 'alert';
                }
                function authHeaders(extra = {}) {
                  const tok = document.getElementById('apiToken').value.trim();
                  if (tok) extra['Authorization'] = 'Bearer ' + tok;
                  return extra;
                }
                function tokenQueryPrefix(sep) {
                  const tok = document.getElementById('apiToken').value.trim();
                  return tok ? `${sep}token=${encodeURIComponent(tok)}` : '';
                }
                async function apiFetch(url, opts = {}) {
                  opts.headers = authHeaders(opts.headers || {});
                  const res = await fetch(url, opts);
                  const data = await res.json().catch(() => ({}));
                  if (!res.ok) {
                    showError(`HTTP ${res.status}: ${data.message || data.errorCode || res.statusText}`);
                  } else {
                    clearError();
                  }
                  return { ok: res.ok, status: res.status, data };
                }
                function appendStream(line) {
                  const el = document.getElementById('streamOut');
                  el.textContent += line + '\\n';
                  el.scrollTop = el.scrollHeight;
                }
                async function loadTopics() {
                  const { data } = await apiFetch('/v1/topics');
                  document.getElementById('topicsOut').textContent = JSON.stringify(data, null, 2);
                }
                async function createTopic() {
                  const name = document.getElementById('newTopic').value;
                  const partitions = parseInt(document.getElementById('newParts').value, 10) || 1;
                  await apiFetch('/v1/topics', {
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
                  const { data } = await apiFetch(`/v1/topics/${encodeURIComponent(topic)}/records`, {
                    method: 'POST', headers: {'Content-Type': 'application/json'},
                    body: JSON.stringify({records: [{partition, key, value}]})
                  });
                  document.getElementById('prodOut').textContent = JSON.stringify(data, null, 2);
                }
                function connectWs() {
                  if (ws) ws.close();
                  const proto = location.protocol === 'https:' ? 'wss:' : 'ws:';
                  ws = new WebSocket(`${proto}//${location.host}/v1/ws${tokenQueryPrefix('?')}`);
                  ws.onopen = () => {
                    const st = document.getElementById('wsStatus');
                    st.textContent = 'WS: Connected'; st.className = 'pill ok';
                    document.getElementById('wsBtn').setAttribute('aria-pressed', 'true');
                    ws.send(JSON.stringify({
                      action: 'subscribe',
                      topic: document.getElementById('subTopic').value,
                      partition: parseInt(document.getElementById('subPart').value, 10) || 0,
                      offset: parseInt(document.getElementById('subOffset').value, 10) || 0
                    }));
                  };
                  ws.onmessage = (e) => appendStream('[WS] ' + e.data);
                  ws.onclose = () => {
                    const st = document.getElementById('wsStatus');
                    st.textContent = 'WS: Disconnected'; st.className = 'pill';
                    document.getElementById('wsBtn').setAttribute('aria-pressed', 'false');
                  };
                }
                function produceWs() {
                  if (!ws || ws.readyState !== 1) return showError('Connect WebSocket first before sending via WS.');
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
                  sse = new EventSource(`/v1/topics/${t}/partitions/${p}/stream?offset=${o}${tokenQueryPrefix('&')}`);
                  sse.addEventListener('record', (e) => appendStream('[SSE] ' + e.data));
                }
                function disconnectStreams() {
                  if (ws) { ws.close(); ws = null; }
                  if (sse) { sse.close(); sse = null; }
                }
                async function scanAgent() {
                  await apiFetch('/v1/agent/scan', { method: 'POST' });
                  loadProposals();
                }
                async function loadProposals() {
                  const { ok, data } = await apiFetch('/v1/agent/proposals');
                  const container = document.getElementById('proposalsList');
                  if (!ok) return;
                  const props = data.proposals || [];
                  if (props.length === 0) {
                    container.innerHTML = '<p class="proposal-meta">No pending or historical lag proposals (threshold: ' + (data.lagThreshold ?? 50) + ' records).</p>';
                    return;
                  }
                  container.innerHTML = '';
                  for (const p of props) {
                    const div = document.createElement('div');
                    div.className = 'proposal';
                    const title = document.createElement('strong');
                    title.textContent = `${p.id} [${p.status}] — ${p.action}`;
                    const meta = document.createElement('div');
                    meta.className = 'proposal-meta';
                    meta.textContent = p.rationale;
                    div.appendChild(title);
                    div.appendChild(meta);
                    if (p.status === 'PENDING_APPROVAL') {
                      const approveBtn = document.createElement('button');
                      approveBtn.type = 'button';
                      approveBtn.className = 'approve';
                      approveBtn.textContent = 'Approve & Execute';
                      approveBtn.setAttribute('aria-label', `Approve proposal ${p.id} for ${p.groupId}`);
                      approveBtn.onclick = () => decideProposal(p.id, 'approve');
                      const rejectBtn = document.createElement('button');
                      rejectBtn.type = 'button';
                      rejectBtn.className = 'reject';
                      rejectBtn.textContent = 'Reject';
                      rejectBtn.setAttribute('aria-label', `Reject proposal ${p.id} for ${p.groupId}`);
                      rejectBtn.onclick = () => decideProposal(p.id, 'reject');
                      div.appendChild(approveBtn);
                      div.appendChild(rejectBtn);
                    }
                    container.appendChild(div);
                  }
                }
                async function decideProposal(id, decision) {
                  await apiFetch(`/v1/agent/proposals/${encodeURIComponent(id)}/${decision}`, {
                    method: 'POST', headers: {'Content-Type': 'application/json'},
                    body: JSON.stringify({ operator: 'console-admin', note: decision + ' via Web Console' })
                  });
                  loadProposals();
                }
                document.addEventListener('keydown', (e) => {
                  if (e.key === 'Escape') { disconnectStreams(); clearError(); }
                });
                loadTopics();
              </script>
            </body>
            </html>
            """;
}
