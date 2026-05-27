// ----- tabs -----
document.querySelectorAll('nav button').forEach(b => {
  b.addEventListener('click', () => {
    document.querySelectorAll('nav button').forEach(x => x.classList.remove('active'));
    document.querySelectorAll('.tab').forEach(x => x.classList.remove('active'));
    b.classList.add('active');
    document.getElementById(b.dataset.tab).classList.add('active');
  });
});

const api = async (path, opts = {}) => {
  const res = await fetch(path, {
    headers: { 'Content-Type': 'application/json' },
    ...opts,
  });
  if (!res.ok) throw new Error((await res.json()).error || res.statusText);
  return res.json();
};

// ----- ADMIN -----
document.getElementById('btn-cluster').onclick = async () => {
  const info = await api('/api/admin/cluster');
  document.getElementById('cluster-out').textContent = JSON.stringify(info, null, 2);
};

document.getElementById('btn-create-topic').onclick = async () => {
  const name = document.getElementById('new-topic-name').value.trim();
  const partitions = Number(document.getElementById('new-topic-parts').value);
  if (!name) return alert('topic name required');
  await api('/api/admin/topics', { method: 'POST', body: JSON.stringify({ name, partitions }) });
  document.getElementById('new-topic-name').value = '';
  await refreshTopics();
};

async function refreshTopics() {
  const topics = await api('/api/admin/topics');
  const tbody = document.querySelector('#topics-table tbody');
  tbody.innerHTML = '';
  topics.forEach(t => {
    const tr = document.createElement('tr');
    tr.innerHTML = `<td>${t.name}</td><td>${t.partitions}</td>
      <td><button class="danger" data-name="${t.name}">Delete</button></td>`;
    tr.querySelector('button').onclick = async () => {
      if (!confirm(`Delete topic ${t.name}?`)) return;
      await api(`/api/admin/topics/${t.name}`, { method: 'DELETE' });
      await refreshTopics();
    };
    tbody.appendChild(tr);
  });
  // also refresh topic selects on other tabs
  ['prod-topic', 'c-topic'].forEach(id => {
    const sel = document.getElementById(id);
    const cur = sel.value;
    sel.innerHTML = topics.map(t => `<option>${t.name}</option>`).join('');
    if (topics.find(t => t.name === cur)) sel.value = cur;
  });
}
document.getElementById('btn-refresh-topics').onclick = refreshTopics;
document.getElementById('btn-reload-topics').onclick = refreshTopics;

document.getElementById('btn-refresh-groups').onclick = async () => {
  const g = await api('/api/admin/groups');
  document.getElementById('groups-out').textContent = JSON.stringify(g, null, 2);
};

// ----- PRODUCER -----
document.getElementById('btn-send').onclick = async () => {
  const topic = document.getElementById('prod-topic').value;
  const key = document.getElementById('prod-key').value.trim();
  const value = document.getElementById('prod-value').value;
  if (!topic || !value) return alert('topic + value required');
  await api('/api/producer/send', {
    method: 'POST',
    body: JSON.stringify({ topic, key: key || undefined, value }),
  });
  document.getElementById('prod-value').value = '';
  await refreshSent();
};

async function refreshSent() {
  const sent = await api('/api/producer/recent');
  const tbody = document.querySelector('#sent-table tbody');
  tbody.innerHTML = sent.map(s => `
    <tr>
      <td>${s.timestamp.slice(11, 19)}</td>
      <td>${s.topic}</td>
      <td><span class="tag p${s.partition % 5}">P${s.partition}</span></td>
      <td>${s.offset}</td>
      <td>${s.key ?? ''}</td>
      <td>${escapeHtml(s.value)}</td>
    </tr>
  `).join('');
}

// ----- CONSUMER -----
document.getElementById('btn-start-consumer').onclick = async () => {
  const name = document.getElementById('c-name').value.trim();
  const groupId = document.getElementById('c-group').value.trim();
  const topic = document.getElementById('c-topic').value;
  const fromBeginning = document.getElementById('c-fb').checked;
  if (!name || !groupId || !topic) return alert('all fields required');
  await api('/api/consumers', {
    method: 'POST',
    body: JSON.stringify({ name, groupId, topic, fromBeginning }),
  });
  document.getElementById('c-name').value = '';
  await refreshConsumers();
};

async function refreshConsumers() {
  const list = await api('/api/consumers');
  const grid = document.getElementById('consumers-grid');
  // keep existing boxes if present, rebuild missing
  const existing = new Set(Array.from(grid.querySelectorAll('.consumer-box')).map(b => b.dataset.name));
  list.forEach(c => {
    if (existing.has(c.name)) return;
    const box = document.createElement('div');
    box.className = 'consumer-box';
    box.dataset.name = c.name;
    box.innerHTML = `
      <header>
        <h4>${c.name} <small style="color:#6b7280">group=${c.groupId} topic=${c.topic}</small></h4>
        <button class="danger" data-stop="${c.name}">Stop</button>
      </header>
      <div class="msgs"></div>
    `;
    box.querySelector('button').onclick = async () => {
      await api(`/api/consumers/${c.name}`, { method: 'DELETE' });
      box.remove();
    };
    grid.appendChild(box);
    // load history
    api(`/api/consumers/${c.name}/messages`).then(msgs => {
      const m = box.querySelector('.msgs');
      msgs.slice().reverse().forEach(x => prependMsg(m, x));
    });
  });
  // remove stopped
  Array.from(grid.querySelectorAll('.consumer-box')).forEach(b => {
    if (!list.find(c => c.name === b.dataset.name)) b.remove();
  });
}

function prependMsg(container, m) {
  const div = document.createElement('div');
  div.className = 'msg';
  div.innerHTML = `
    <span class="tag p${m.partition % 5}">P${m.partition}</span>
    <span style="color:#6b7280">off ${m.offset}</span>
    <span style="color:#6b7280">${m.key ?? '<no-key>'}</span>
    <span>${escapeHtml(m.value)}</span>
  `;
  container.prepend(div);
  // cap rendered messages
  while (container.children.length > 30) container.lastChild.remove();
}

function escapeHtml(s) {
  return String(s).replace(/[&<>"']/g, c => ({
    '&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'
  }[c]));
}

// ----- live stream (SSE) -----
const es = new EventSource('/api/stream');
es.onmessage = (ev) => {
  const m = JSON.parse(ev.data);
  const box = document.querySelector(`.consumer-box[data-name="${m.consumerName}"]`);
  if (box) prependMsg(box.querySelector('.msgs'), m);
};
es.onerror = () => console.warn('SSE disconnected, will retry...');

// ----- initial load -----
(async () => {
  try { await refreshTopics(); } catch (e) { console.warn(e.message); }
  try { await refreshSent(); } catch (e) {}
  try { await refreshConsumers(); } catch (e) {}
})();
setInterval(refreshSent, 3000);
