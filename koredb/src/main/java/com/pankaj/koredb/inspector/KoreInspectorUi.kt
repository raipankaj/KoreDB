/*
 * Copyright 2026 KoreDB Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.pankaj.koredb.inspector

/**
 * Self-contained dark-mode HTML/CSS/JS inspector SPA (zero external CDN requests).
 */
internal object KoreInspectorUi {
    val HTML: String = """
<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1.0">
<title>KoreDB Live Inspector</title>
<style>
  :root {
    --bg: #0d1117; --panel: #161b22; --border: #30363d; --text: #e6edf3;
    --muted: #8b949e; --accent: #58a6ff; --green: #3fb950; --red: #f85149; --amber: #d29922;
  }
  * { box-sizing: border-box; margin: 0; padding: 0; }
  body { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, monospace; background: var(--bg); color: var(--text); height: 100vh; display: flex; flex-direction: column; font-size: 13px; }
  header { display: flex; align-items: center; justify-content: space-between; padding: 10px 18px; background: var(--panel); border-bottom: 1px solid var(--border); }
  .brand { display: flex; align-items: center; gap: 10px; font-weight: 700; font-size: 15px; }
  .badge { padding: 2px 8px; border-radius: 10px; font-size: 11px; font-weight: 600; background: #1f6feb33; color: var(--accent); border: 1px solid #1f6feb66; }
  .badge.ro { background: #d2992222; color: var(--amber); border-color: #d2992266; }
  nav { display: flex; gap: 4px; padding: 0 18px; background: var(--panel); border-bottom: 1px solid var(--border); }
  nav button { background: none; border: none; color: var(--muted); padding: 10px 14px; cursor: pointer; font-weight: 600; border-bottom: 2px solid transparent; }
  nav button.active { color: var(--accent); border-bottom-color: var(--accent); }
  main { flex: 1; overflow: auto; padding: 16px 18px; }
  .tab { display: none; height: 100%; }
  .tab.active { display: block; }
  .grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(190px, 1fr)); gap: 12px; margin-bottom: 16px; }
  .card { background: var(--panel); border: 1px solid var(--border); border-radius: 8px; padding: 12px 14px; }
  .card .label { color: var(--muted); font-size: 11px; text-transform: uppercase; letter-spacing: .5px; }
  .card .value { font-size: 20px; font-weight: 700; margin-top: 4px; color: var(--text); }
  .btn { background: #21262d; color: var(--text); border: 1px solid var(--border); border-radius: 6px; padding: 6px 12px; cursor: pointer; font-size: 12px; }
  .btn:hover { background: #30363d; }
  .btn.primary { background: #1f6feb; border-color: #388bfd; }
  .btn.danger { background: #da363322; border-color: #f8514966; color: var(--red); }
  input, select, textarea { background: #0d1117; color: var(--text); border: 1px solid var(--border); border-radius: 6px; padding: 6px 9px; font-family: inherit; font-size: 12px; }
  .toolbar { display: flex; flex-wrap: wrap; gap: 8px; align-items: center; margin-bottom: 12px; }
  .split { display: grid; grid-template-columns: 220px 1fr; gap: 14px; min-height: 70vh; }
  .sidebar { background: var(--panel); border: 1px solid var(--border); border-radius: 8px; padding: 8px; overflow-y: auto; }
  .sidebar-item { display: flex; justify-content: space-between; padding: 7px 10px; border-radius: 5px; cursor: pointer; color: var(--text); }
  .sidebar-item:hover, .sidebar-item.active { background: #1f6feb33; color: var(--accent); }
  table { width: 100%; border-collapse: collapse; background: var(--panel); border: 1px solid var(--border); border-radius: 8px; overflow: hidden; }
  th, td { text-align: left; padding: 8px 10px; border-bottom: 1px solid var(--border); vertical-align: top; }
  th { color: var(--muted); font-size: 11px; text-transform: uppercase; background: #12171e; }
  pre { background: #0d1117; border: 1px solid var(--border); border-radius: 6px; padding: 10px; overflow: auto; font-size: 12px; white-space: pre-wrap; word-break: break-word; }
  .status { font-size: 12px; color: var(--muted); }
  .ok { color: var(--green); } .err { color: var(--red); }
  #graphSvg { width: 100%; height: 340px; background: #0d1117; border: 1px solid var(--border); border-radius: 8px; margin-bottom: 12px; }
  .doc-editor { margin-top: 12px; background: var(--panel); border: 1px solid var(--border); border-radius: 8px; padding: 12px; }
</style>
</head>
<body>
<header>
  <div class="brand">KoreDB Live Inspector <span id="modeBadge" class="badge">RW</span></div>
  <div class="status" id="globalStatus">Ready</div>
</header>
<nav>
  <button class="active" onclick="switchTab('overview', this)">Overview</button>
  <button onclick="switchTab('collections', this)">Collections</button>
  <button onclick="switchTab('graph', this)">Graph &amp; Memory</button>
  <button onclick="switchTab('vectors', this)">Vectors</button>
  <button onclick="switchTab('kv', this)">Raw LSM Keys</button>
</nav>
<main>
  <section id="tab-overview" class="tab active">
    <div class="toolbar">
      <button class="btn primary" onclick="loadOverview()">Refresh Telemetry</button>
      <button class="btn" onclick="runIntegrity()">Verify Integrity</button>
      <button class="btn rw-only" onclick="runAction('flush')">Flush WAL</button>
      <button class="btn rw-only" onclick="runAction('compact')">Compact SSTables</button>
      <button class="btn rw-only" onclick="runAction('trim-memory')">Trim Memory</button>
    </div>
    <div id="metricsGrid" class="grid"></div>
    <div id="integrityPanel" class="card" style="display:none;margin-top:10px;"></div>
  </section>

  <section id="tab-collections" class="tab">
    <div class="split">
      <div class="sidebar" id="collectionList"><div class="status">Loading...</div></div>
      <div>
        <div class="toolbar">
          <input id="docPrefix" placeholder="ID prefix filter" style="width:160px">
          <button class="btn" onclick="docOffset=0;loadDocs()">Load</button>
          <input id="bm25Query" placeholder="BM25 keyword search" style="width:200px">
          <button class="btn primary" onclick="runBm25()">Search BM25</button>
          <button class="btn" onclick="prevDocs()">Prev</button>
          <button class="btn" onclick="nextDocs()">Next</button>
          <span class="status" id="docPageInfo"></span>
        </div>
        <table>
          <thead><tr><th style="width:22%">ID</th><th style="width:10%">Size</th><th style="width:10%">Format</th><th>Value Preview</th></tr></thead>
          <tbody id="docsBody"></tbody>
        </table>
        <div id="docEditor" class="doc-editor" style="display:none;">
          <div class="toolbar">
            <strong id="editorTitle">Document</strong>
            <button class="btn primary rw-only" onclick="saveDoc()">Save (PUT)</button>
            <button class="btn danger rw-only" onclick="deleteDoc()">Delete</button>
            <button class="btn" onclick="document.getElementById('docEditor').style.display='none'">Close</button>
          </div>
          <textarea id="editorText" style="width:100%;height:170px;"></textarea>
        </div>
      </div>
    </div>
  </section>

  <section id="tab-graph" class="tab">
    <div class="toolbar">
      <input id="graphLabel" placeholder="Filter by label (optional)" style="width:200px">
      <input id="graphLimit" type="number" value="40" min="1" max="200" style="width:80px">
      <button class="btn primary" onclick="loadGraph()">Load Graph</button>
    </div>
    <svg id="graphSvg" viewBox="0 0 900 340"></svg>
    <div class="card" style="margin-bottom:12px;">
      <div class="label" style="margin-bottom:6px;">Mermaid Export</div>
      <pre id="mermaidOut">Click Load Graph to render.</pre>
    </div>
    <table>
      <thead><tr><th>Node ID</th><th>Labels</th><th>Properties</th></tr></thead>
      <tbody id="graphBody"></tbody>
    </table>
  </section>

  <section id="tab-vectors" class="tab">
    <div class="toolbar"><button class="btn primary" onclick="loadVectors()">Refresh Vector Collections</button></div>
    <table>
      <thead><tr><th>Name</th><th>Dims</th><th>Metric</th><th>Nodes</th><th>Deleted</th><th>Edges</th><th>Levels</th><th>Quantized</th></tr></thead>
      <tbody id="vectorsBody"></tbody>
    </table>
  </section>

  <section id="tab-kv" class="tab">
    <div class="toolbar">
      <select id="kvPrefixSelect" onchange="document.getElementById('kvPrefix').value=this.value">
        <option value="doc:">doc:</option>
        <option value="idx:">idx:</option>
        <option value="idx_num:">idx_num:</option>
        <option value="fts:">fts:</option>
        <option value="g:v:">g:v:</option>
        <option value="g:e:">g:e:</option>
        <option value="ttl:">ttl:</option>
        <option value="cdc:">cdc:</option>
        <option value="">(all keys)</option>
      </select>
      <input id="kvPrefix" value="doc:" style="width:180px">
      <button class="btn primary" onclick="kvOffset=0;loadKv()">Scan</button>
      <button class="btn" onclick="kvOffset=Math.max(0,kvOffset-50);loadKv()">Prev</button>
      <button class="btn" onclick="kvOffset+=50;loadKv()">Next</button>
      <span class="status" id="kvInfo"></span>
    </div>
    <table>
      <thead><tr><th style="width:38%">Key</th><th style="width:10%">Bytes</th><th>Value Preview</th></tr></thead>
      <tbody id="kvBody"></tbody>
    </table>
  </section>
</main>
<script>
let isReadOnly = false, activeCollection = null, docOffset = 0, docLimit = 50, kvOffset = 0, activeDocId = null;

function setStatus(msg, ok=true) {
  const el = document.getElementById('globalStatus');
  el.textContent = msg;
  el.className = 'status ' + (ok ? 'ok' : 'err');
}
function esc(s) {
  return String(s ?? '').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;');
}
function fmtBytes(b) {
  if (b < 1024) return b + ' B';
  if (b < 1048576) return (b/1024).toFixed(1) + ' KB';
  return (b/1048576).toFixed(2) + ' MB';
}
function switchTab(id, btn) {
  document.querySelectorAll('.tab').forEach(t => t.classList.remove('active'));
  document.querySelectorAll('nav button').forEach(b => b.classList.remove('active'));
  document.getElementById('tab-' + id).classList.add('active');
  btn.classList.add('active');
  if (id === 'overview') loadOverview();
  if (id === 'collections') loadCollections();
  if (id === 'graph') loadGraph();
  if (id === 'vectors') loadVectors();
  if (id === 'kv') loadKv();
}
async function api(path, opts) {
  const r = await fetch(path, opts);
  const txt = await r.text();
  if (!r.ok) throw new Error(r.status + ': ' + txt);
  return txt ? JSON.parse(txt) : null;
}
function applyReadOnly() {
  const badge = document.getElementById('modeBadge');
  badge.textContent = isReadOnly ? 'READ-ONLY' : 'READ-WRITE';
  badge.className = 'badge' + (isReadOnly ? ' ro' : '');
  document.querySelectorAll('.rw-only').forEach(el => {
    el.style.display = isReadOnly ? 'none' : '';
  });
}
async function loadOverview() {
  try {
    const d = await api('/api/overview');
    isReadOnly = !!d.readOnly;
    applyReadOnly();
    const m = d.metrics, bc = d.blockCache, mv = d.mvcc;
    const cards = [
      ['Reads', m.readCount], ['Writes', m.writeCount], ['WAL Syncs', m.walSyncCount],
      ['Compactions', m.compactionCount], ['Active SSTables', m.activeSSTables],
      ['MemTable Entries', m.memTableEntries], ['MemTable RAM', fmtBytes(m.memTableSizeBytes)],
      ['Disk Usage', fmtBytes(m.totalDiskUsageBytes)],
      ['BlockCache Size', fmtBytes(bc.sizeBytes)],
      ['BlockCache Hit Ratio', (bc.hitRatio * 100).toFixed(1) + '%'],
      ['Active MVCC Txs', mv.activeTransactions],
      ['MVCC Undo RAM', fmtBytes(mv.undoHistoryBytes)]
    ];
    document.getElementById('metricsGrid').innerHTML = cards.map(([l,v]) =>
      '<div class="card"><div class="label">' + esc(l) + '</div><div class="value">' + esc(v) + '</div></div>'
    ).join('');
    setStatus('Telemetry updated');
  } catch (e) { setStatus(e.message, false); }
}
async function runIntegrity() {
  try {
    const r = await api('/api/integrity');
    const p = document.getElementById('integrityPanel');
    p.style.display = 'block';
    p.innerHTML = '<div class="label">Integrity Check (' + r.durationMs + ' ms)</div>' +
      '<div style="margin-top:6px" class="' + (r.isHealthy ? 'ok' : 'err') + '">' +
      (r.isHealthy ? 'HEALTHY' : 'ISSUES DETECTED') + ' — ' + r.sstablesChecked + ' SSTables, ' + r.totalKeysChecked + ' keys checked</div>' +
      (r.issues.length ? '<pre style="margin-top:8px">' + esc(r.issues.join('\n')) + '</pre>' : '');
    setStatus('Integrity check complete');
  } catch (e) { setStatus(e.message, false); }
}
async function runAction(name) {
  try {
    await api('/api/actions/' + name, { method: 'POST' });
    setStatus('Action "' + name + '" completed');
    loadOverview();
  } catch (e) { setStatus(e.message, false); }
}
async function loadCollections() {
  try {
    const d = await api('/api/collections');
    const list = document.getElementById('collectionList');
    if (!d.collections.length) {
      list.innerHTML = '<div class="status">No collections found</div>';
      return;
    }
    list.innerHTML = d.collections.map(c =>
      '<div class="sidebar-item ' + (c.name === activeCollection ? 'active' : '') + '" onclick="selectCollection(\'' + esc(c.name) + '\')">' +
      '<span>' + esc(c.name) + '</span><span class="status">' + (c.registered ? 'reg' : 'disk') + '</span></div>'
    ).join('');
    if (!activeCollection) selectCollection(d.collections[0].name);
  } catch (e) { setStatus(e.message, false); }
}
function selectCollection(name) {
  activeCollection = name;
  docOffset = 0;
  document.getElementById('docEditor').style.display = 'none';
  loadCollectionsListHighlight();
  loadDocs();
}
function loadCollectionsListHighlight() {
  document.querySelectorAll('.sidebar-item').forEach(el => {
    el.classList.toggle('active', el.firstChild && el.firstChild.textContent === activeCollection);
  });
}
async function loadDocs() {
  if (!activeCollection) return;
  try {
    const prefix = encodeURIComponent(document.getElementById('docPrefix').value || '');
    const d = await api('/api/collections/' + encodeURIComponent(activeCollection) + '/docs?limit=' + docLimit + '&offset=' + docOffset + '&prefix=' + prefix);
    document.getElementById('docPageInfo').textContent = 'offset ' + docOffset + ', showing ' + d.docs.length;
    const body = document.getElementById('docsBody');
    body.innerHTML = d.docs.map(doc =>
      '<tr style="cursor:pointer" onclick=\'openEditor(' + JSON.stringify(doc.id) + ',' + JSON.stringify(doc.value) + ')\'>' +
      '<td>' + esc(doc.id) + '</td><td>' + doc.sizeBytes + ' B</td><td>' + esc(doc.format) + '</td><td>' +
      esc((doc.value || '').slice(0, 140)) + '</td></tr>'
    ).join('');
  } catch (e) { setStatus(e.message, false); }
}
function prevDocs() { docOffset = Math.max(0, docOffset - docLimit); loadDocs(); }
function nextDocs() { docOffset += docLimit; loadDocs(); }
async function runBm25() {
  if (!activeCollection) return;
  const q = document.getElementById('bm25Query').value.trim();
  if (!q) return loadDocs();
  try {
    const d = await api('/api/collections/' + encodeURIComponent(activeCollection) + '/bm25?q=' + encodeURIComponent(q) + '&limit=20');
    document.getElementById('docPageInfo').textContent = 'BM25 hits: ' + d.results.length;
    document.getElementById('docsBody').innerHTML = d.results.map(r =>
      '<tr style="cursor:pointer" onclick=\'openEditor(' + JSON.stringify(r.id) + ',' + JSON.stringify(r.value) + ')\'>' +
      '<td>' + esc(r.id) + '</td><td>' + r.score.toFixed(3) + '</td><td>bm25</td><td>' + esc((r.value || '').slice(0, 140)) + '</td></tr>'
    ).join('');
  } catch (e) { setStatus(e.message, false); }
}
function openEditor(id, value) {
  activeDocId = id;
  let formatted = value;
  try { formatted = JSON.stringify(JSON.parse(value), null, 2); } catch (_) {}
  document.getElementById('editorTitle').textContent = activeCollection + ' / ' + id;
  document.getElementById('editorText').value = formatted;
  document.getElementById('docEditor').style.display = 'block';
  applyReadOnly();
}
async function saveDoc() {
  if (!activeCollection || !activeDocId) return;
  try {
    await api('/api/collections/' + encodeURIComponent(activeCollection) + '/docs/' + encodeURIComponent(activeDocId), {
      method: 'PUT',
      headers: { 'Content-Type': 'application/json' },
      body: document.getElementById('editorText').value
    });
    setStatus('Saved ' + activeDocId);
    loadDocs();
  } catch (e) { setStatus(e.message, false); }
}
async function deleteDoc() {
  if (!activeCollection || !activeDocId) return;
  try {
    await api('/api/collections/' + encodeURIComponent(activeCollection) + '/docs/' + encodeURIComponent(activeDocId), { method: 'DELETE' });
    setStatus('Deleted ' + activeDocId);
    document.getElementById('docEditor').style.display = 'none';
    loadDocs();
  } catch (e) { setStatus(e.message, false); }
}
async function loadVectors() {
  try {
    const d = await api('/api/vectors');
    document.getElementById('vectorsBody').innerHTML = d.vectors.map(v =>
      '<tr><td>' + esc(v.name) + '</td><td>' + v.dimensions + '</td><td>' + esc(v.metric) + '</td>' +
      '<td>' + v.stats.totalNodes + '</td><td>' + v.stats.deletedNodes + '</td><td>' + v.stats.totalEdges + '</td>' +
      '<td>' + v.stats.levels + '</td><td>' + v.stats.quantized + '</td></tr>'
    ).join('') || '<tr><td colspan="8" class="status">No registered vector collections</td></tr>';
  } catch (e) { setStatus(e.message, false); }
}
async function loadGraph() {
  try {
    const label = encodeURIComponent(document.getElementById('graphLabel').value || '');
    const limit = Number(document.getElementById('graphLimit').value || 40);
    const d = await api('/api/graph?limit=' + limit + '&label=' + label);
    document.getElementById('mermaidOut').textContent = d.mermaid;
    document.getElementById('graphBody').innerHTML = d.nodes.map(n =>
      '<tr><td>' + esc(n.id) + '</td><td>' + esc(n.labels.join(', ')) + '</td><td>' + esc(JSON.stringify(n.properties)) + '</td></tr>'
    ).join('') || '<tr><td colspan="3" class="status">No graph nodes found</td></tr>';
    renderSvgGraph(d.nodes, d.edges);
  } catch (e) { setStatus(e.message, false); }
}
function renderSvgGraph(nodes, edges) {
  const svg = document.getElementById('graphSvg');
  if (!nodes.length) { svg.innerHTML = '<text x="20" y="34" fill="#8b949e">No nodes to visualize</text>'; return; }
  const cx = 450, cy = 170, r = Math.min(340, 125);
  const pos = {};
  nodes.forEach((n, i) => {
    const a = (2 * Math.PI * i) / nodes.length;
    pos[n.id] = { x: cx + (r * 2.2) * Math.cos(a), y: cy + r * Math.sin(a) };
  });
  let out = '';
  edges.forEach(e => {
    const s = pos[e.source], t = pos[e.target];
    if (!s || !t) return;
    out += '<line x1="'+s.x+'" y1="'+s.y+'" x2="'+t.x+'" y2="'+t.y+'" stroke="#30363d" stroke-width="1.5"/>';
  });
  nodes.forEach(n => {
    const p = pos[n.id];
    out += '<circle cx="'+p.x+'" cy="'+p.y+'" r="11" fill="#1f6feb" stroke="#58a6ff" stroke-width="1.5"/>';
    out += '<text x="'+(p.x+14)+'" y="'+(p.y+4)+'" fill="#e6edf3" font-size="11">' + esc(n.id.slice(0,22)) + '</text>';
  });
  svg.innerHTML = out;
}
async function loadKv() {
  try {
    const prefix = encodeURIComponent(document.getElementById('kvPrefix').value || '');
    const d = await api('/api/kv?prefix=' + prefix + '&limit=50&offset=' + kvOffset);
    document.getElementById('kvInfo').textContent = 'offset ' + kvOffset + ', showing ' + d.entries.length;
    document.getElementById('kvBody').innerHTML = d.entries.map(e =>
      '<tr><td>' + esc(e.key) + '</td><td>' + e.sizeBytes + ' B</td><td>' + esc(e.preview) + '</td></tr>'
    ).join('');
  } catch (e) { setStatus(e.message, false); }
}
loadOverview();
</script>
</body>
</html>
""".trimIndent()
}
