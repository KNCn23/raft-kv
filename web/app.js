const text = {
  en: {
    title: 'Crash the leader',
    intro: 'Five nodes keep copies of one log. Crash them or cut the network: as long as three can talk, the store keeps working and no confirmed write is lost.',
    source: 'Source on GitHub', lang: 'Türkçe', loading: 'Loading the cluster (1.3 MB)…',
    failed: 'The cluster could not be loaded. Reload the page to try again.',
    actions: 'Faults', crashLeader: 'Crash the leader', cutLeader: 'Cut the leader off', repair: 'Repair everything',
    speed: 'Speed', pause: 'Pause', slow: 'Slow', normal: 'Normal', fast: 'Fast',
    network: 'The network', logs: 'The raft',
    logsIntro: 'Each timber is the log on one node’s disk. Once a majority has an entry, it is tied down and can never change. Striped entries are not confirmed yet. Every election starts a new term with its own colour.',
    legendHeartbeat: 'heartbeats and answers', legendEntries: 'log entries', legendVote: 'votes',
    client: 'Write something', key: 'Key', value: 'Value', write: 'Write', read: 'Read', delete: 'Delete',
    clientNote: 'You can reach every node, even when they cannot reach each other.',
    idle: 'Ready for the next request.',
    feed: 'What happened',
    footer: 'The Raft, log file and store code on this page is the code of the real server, compiled to WebAssembly. Only the network, the disks and the clock are simulated; the clock runs slower than a real cluster so that you can follow it.',
    node: n => `Node ${n}`, term: n => `term ${n}`,
    roles: { leader: 'leader', follower: 'follower', candidate: 'candidate', down: 'crashed' },
    away: 'cut off', newLeader: 'leader', deleted: 'deleted',
    crash: 'Crash', restart: 'Restart', cut: 'Cut off', join: 'Reconnect',
    crashNode: n => `Crash node ${n}`, restartNode: n => `Restart node ${n}`,
    cutNode: n => `Cut node ${n} off`, joinNode: n => `Reconnect node ${n}`,
    entry: (i, t, tied) => `Entry ${i}, term ${t}, ${tied ? 'confirmed' : 'not confirmed'}`,
    asking: { put: r => `Writing ${r.key} = ${r.value}`, get: r => `Reading ${r.key}`, delete: r => `Deleting ${r.key}` },
    waiting: (r, more) => `, waiting for node ${r.node}${more ? `. ${more} more after this` : ''}`,
    full: 'Too many requests are waiting. Repair the cluster first.',
    events: {
      crash: e => `Node ${e.node} crashed.`,
      restart: e => `Node ${e.node} restarted with ${e.count ?? 0} entries from its disk.`,
      away: e => `Node ${e.node} was cut off from the rest.`,
      back: e => `Node ${e.node} was reconnected.`,
      candidate: e => `Node ${e.node} heard from no leader and asks for votes in term ${e.term}.`,
      leader: e => `Node ${e.node} was elected leader of term ${e.term}.`,
      stepdown: e => `Node ${e.node} is no longer the leader of term ${e.term}.`,
      replaced: e => `Node ${e.node} dropped ${e.count} unconfirmed ${e.count === 1 ? 'entry' : 'entries'} to match the leader.`,
      put: e => `Written: ${e.key} = ${e.value}`,
      delete: e => `Deleted: ${e.key}`,
      get: e => `Read: ${e.key} = ${e.value}`,
      'get-missing': e => `Read: ${e.key} has no value`,
      'delete-missing': e => `Deleted: ${e.key} had no value`,
    },
  },
  tr: {
    title: 'Lideri çökert',
    intro: 'Beş düğüm aynı günlüğün kopyasını tutuyor. Düğümleri çökert ya da ağı kes: üçü konuşabildiği sürece depo çalışır ve onaylanmış hiçbir yazı kaybolmaz.',
    source: 'GitHub’daki kaynak kod', lang: 'English', loading: 'Küme yükleniyor (1,3 MB)…',
    failed: 'Küme yüklenemedi. Yeniden denemek için sayfayı yenile.',
    actions: 'Arızalar', crashLeader: 'Lideri çökert', cutLeader: 'Lideri ağdan kes', repair: 'Hepsini onar',
    speed: 'Hız', pause: 'Durdur', slow: 'Yavaş', normal: 'Normal', fast: 'Hızlı',
    network: 'Ağ', logs: 'Sal',
    logsIntro: 'Her kütük, bir düğümün diskindeki günlük. Bir kayıt çoğunluğa ulaşınca halatla bağlanır ve artık değişemez. Çizgili kayıtlar henüz onaylanmadı. Her seçim, kendi rengiyle yeni bir dönem başlatır.',
    legendHeartbeat: 'yaşam sinyalleri ve yanıtlar', legendEntries: 'günlük kayıtları', legendVote: 'oylar',
    client: 'Bir şey yaz', key: 'Anahtar', value: 'Değer', write: 'Yaz', read: 'Oku', delete: 'Sil',
    clientNote: 'Düğümler birbirine ulaşamasa da sen hepsine ulaşabilirsin.',
    idle: 'Yeni istek için hazır.',
    feed: 'Neler oldu',
    footer: 'Bu sayfadaki Raft, günlük dosyası ve depo kodu, gerçek sunucunun WebAssembly’ye derlenmiş kodudur. Yalnızca ağ, diskler ve saat simülasyondur; takip edebilmen için saat gerçek bir kümeden yavaş işler.',
    node: n => `Düğüm ${n}`, term: n => `dönem ${n}`,
    roles: { leader: 'lider', follower: 'takipçi', candidate: 'aday', down: 'çöktü' },
    away: 'ağdan kesik', newLeader: 'lider', deleted: 'silindi',
    crash: 'Çökert', restart: 'Başlat', cut: 'Ağdan kes', join: 'Bağla',
    crashNode: n => `Düğüm ${n}: çökert`, restartNode: n => `Düğüm ${n}: yeniden başlat`,
    cutNode: n => `Düğüm ${n}: ağdan kes`, joinNode: n => `Düğüm ${n}: ağa bağla`,
    entry: (i, t, tied) => `Kayıt ${i}, dönem ${t}, ${tied ? 'onaylı' : 'onaylanmadı'}`,
    asking: { put: r => `Yazılıyor: ${r.key} = ${r.value}`, get: r => `Okunuyor: ${r.key}`, delete: r => `Siliniyor: ${r.key}` },
    waiting: (r, more) => `, düğüm ${r.node} bekleniyor${more ? `. Sırada ${more} istek daha var` : ''}`,
    full: 'Çok fazla istek bekliyor. Önce kümeyi onar.',
    events: {
      crash: e => `Düğüm ${e.node} çöktü.`,
      restart: e => `Düğüm ${e.node}, diskindeki ${e.count ?? 0} kayıtla yeniden başladı.`,
      away: e => `Düğüm ${e.node} ağdan kesildi.`,
      back: e => `Düğüm ${e.node} ağa yeniden bağlandı.`,
      candidate: e => `Düğüm ${e.node} liderden haber alamadı, dönem ${e.term} için oy istiyor.`,
      leader: e => `Düğüm ${e.node}, dönem ${e.term} lideri seçildi.`,
      stepdown: e => `Düğüm ${e.node} artık dönem ${e.term} lideri değil.`,
      replaced: e => `Düğüm ${e.node}, liderle uyuşmak için onaylanmamış ${e.count} kaydı sildi.`,
      put: e => `Yazıldı: ${e.key} = ${e.value}`,
      delete: e => `Silindi: ${e.key}`,
      get: e => `Okundu: ${e.key} = ${e.value}`,
      'get-missing': e => `Okundu: ${e.key} için değer yok`,
      'delete-missing': e => `Silindi: ${e.key} zaten yoktu`,
    },
  },
};

const $ = id => document.getElementById(id);
const paints = ['#e8bb6c', '#a3bf78', '#e2946f', '#94b1dd', '#cf9dc6', '#7fc0b4'];
const paint = term => paints[(term - 1) % paints.length];
const values = ['blue', 'green', 'amber', 'violet', 'coral', 'teal', 'white', 'indigo'];
const size = 5;
const reduced = matchMedia('(prefers-reduced-motion: reduce)');

let lang = 'en';
try { lang = localStorage.getItem('lang') || (navigator.language.startsWith('tr') ? 'tr' : 'en'); } catch {}
if (!text[lang]) lang = 'en';
let t = text[lang];
let demo, state, rate = 1, version = -1, suggested = 0, full = false;
const feed = [];

function el(tag, attributes = {}, ...children) {
  const node = document.createElement(tag);
  for (const [name, value] of Object.entries(attributes)) node.setAttribute(name, value);
  node.append(...children);
  return node;
}
function svg(tag, attributes = {}) {
  const node = document.createElementNS('http://www.w3.org/2000/svg', tag);
  for (const [name, value] of Object.entries(attributes)) node.setAttribute(name, value);
  return node;
}

function translate() {
  t = text[lang];
  document.documentElement.lang = lang;
  for (const node of document.querySelectorAll('[data-t]')) node.textContent = t[node.dataset.t];
  for (const node of document.querySelectorAll('[data-tLabel], [data-t-label]')) node.setAttribute('aria-label', t[node.dataset.tLabel]);
  $('lang').textContent = t.lang;
  $('lang').lang = lang === 'en' ? 'tr' : 'en';
  if (state) { buildRows(); renderState(); renderFeed(); }
}

// The map

const center = { x: 220, y: 200 };
const angle = i => (i / size) * 2 * Math.PI - Math.PI / 2;
const at = (i, radius) => ({ x: center.x + radius * Math.cos(angle(i)), y: center.y + radius * Math.sin(angle(i)) });
const spots = Array.from({ length: size }, (_, i) => at(i, 135));
const shapes = [];
const links = [];
const dots = new Map();
const circumference = 2 * Math.PI * 38;

function buildMap() {
  for (let a = 0; a < size; a++) {
    for (let b = a + 1; b < size; b++) {
      const line = svg('line');
      $('links').append(line);
      links.push({ a, b, line });
    }
  }
  for (let i = 0; i < size; i++) {
    const group = svg('g', { class: 'node' });
    const timer = svg('circle', { class: 'timer', r: 38, transform: 'rotate(-90)', 'stroke-dasharray': circumference });
    const name = svg('text', { class: 'name', y: 5 });
    name.textContent = i + 1;
    const term = svg('text', { class: 'term', y: 19 });
    const role = svg('text', { class: 'role', y: 57 });
    group.append(svg('circle', { class: 'body', r: 31 }), timer, name, term, role);
    group.addEventListener('click', () => toggle(i));
    $('nodes').append(group);
    shapes.push({ group, timer, term, role });
  }
}

function renderMap(frame, elapsed) {
  const ease = reduced.matches ? 1 : 1 - Math.exp(-elapsed / 140);
  for (let i = 0; i < size; i++) {
    const goal = at(i, state.nodes[i].away ? 160 : 118);
    spots[i].x += (goal.x - spots[i].x) * ease;
    spots[i].y += (goal.y - spots[i].y) * ease;
    shapes[i].group.setAttribute('transform', `translate(${spots[i].x} ${spots[i].y})`);
    shapes[i].timer.setAttribute('stroke-dashoffset', circumference * (1 - frame.timers[i]));
  }
  for (const { a, b, line } of links) {
    line.setAttribute('x1', spots[a].x); line.setAttribute('y1', spots[a].y);
    line.setAttribute('x2', spots[b].x); line.setAttribute('y2', spots[b].y);
  }
  const alive = new Set();
  for (const m of frame.messages) {
    alive.add(m.id);
    let dot = dots.get(m.id);
    if (!dot) {
      const vote = m.type.startsWith('vote');
      if (m.entries > 0) {
        dot = svg('rect', { x: -11, y: -5, width: 22, height: 10, rx: 4, fill: paint(state.nodes[m.from - 1].term), stroke: '#12323a', 'stroke-width': 1.5 });
      } else {
        dot = svg('circle', { r: m.type.endsWith('?') ? 5 : 3.5, fill: vote ? '#b3261a' : '#12323a' });
      }
      $('messages').append(dot);
      dots.set(m.id, dot);
    }
    const way = Math.min(1, Math.max(0, (frame.now - m.sent) / (m.arrives - m.sent)));
    const from = spots[m.from - 1], to = spots[m.to - 1];
    const dx = to.x - from.x, dy = to.y - from.y, length = Math.hypot(dx, dy);
    // Answers and requests keep to their own side of the line. Without motion
    // a message just stands in the middle of it.
    const place = reduced.matches ? 0.5 : 34 / length + way * (1 - 68 / length);
    const x = from.x + dx * place - dy / length * 5, y = from.y + dy * place + dx / length * 5;
    dot.setAttribute('transform', `translate(${x} ${y}) rotate(${Math.atan2(dy, dx) * 180 / Math.PI})`);
    dot.setAttribute('opacity', m.lost ? Math.max(0, 1 - way * 2) : 1);
  }
  for (const [id, dot] of dots) {
    if (!alive.has(id)) { dot.remove(); dots.delete(id); }
  }
}

// The logs

const rows = [];
let numbers;

function buildRows() {
  rows.length = 0;
  numbers = el('div', { class: 'plank', 'aria-hidden': 'true' });
  $('raft').replaceChildren(el('div', { class: 'row numbers' }, el('div', { class: 'head' }), numbers));
  for (let i = 0; i < size; i++) {
    const role = el('small');
    const crash = el('button', { type: 'button' });
    const cut = el('button', { type: 'button' });
    crash.addEventListener('click', () => toggle(i));
    cut.addEventListener('click', () => { demo.setAway(i + 1, !state.nodes[i].away); update(); });
    const plank = el('div', { class: 'plank', role: 'list', 'aria-label': t.node(i + 1) });
    const row = el('div', { class: 'row' },
      el('div', { class: 'head' }, el('div', {}, el('strong', {}, t.node(i + 1)), role), el('div', { class: 'tools' }, crash, cut)), plank);
    $('raft').append(row);
    rows.push({ row, role, crash, cut, plank, shown: new Map() });
  }
}

function renderState() {
  const width = numbers.clientWidth - 28;
  const columns = Math.max(4, Math.floor(width / 76));
  const longest = Math.max(...state.nodes.map(n => n.log.length));
  const first = Math.max(0, longest - columns);
  $('raft').style.setProperty('--columns', columns);
  numbers.replaceChildren(...Array.from({ length: Math.min(columns, longest) }, (_, i) => el('span', {}, String(first + i + 1))));

  state.nodes.forEach((node, i) => {
    const shape = shapes[i], view = rows[i];
    shape.group.setAttribute('class', `node ${node.role}`);
    shape.term.textContent = t.term(node.term);
    shape.role.textContent = t.roles[node.role];
    view.row.className = `row ${node.role}${node.away ? ' away' : ''}`;
    view.role.textContent = `${t.roles[node.role]}, ${node.away ? t.away : t.term(node.term)}`;
    view.crash.textContent = node.up ? t.crash : t.restart;
    view.crash.setAttribute('aria-label', (node.up ? t.crashNode : t.restartNode)(i + 1));
    view.cut.textContent = node.away ? t.join : t.cut;
    view.cut.setAttribute('aria-label', (node.away ? t.joinNode : t.cutNode)(i + 1));

    const shown = new Map();
    const cells = node.log.slice(first).map((entry, k) => {
      const index = first + k + 1;
      const id = `${index}.${entry.term}`;
      const cell = view.shown.get(id) ?? el('div', { role: 'listitem' }, el('b'), el('span'));
      const fresh = !view.shown.has(id) && view.shown.size > 0;
      cell.className = `entry ${entry.safe ? 'tied' : 'loose'}${fresh || cell.classList.contains('new') ? ' new' : ''}`;
      cell.style.setProperty('--paint', paint(entry.term));
      cell.style.gridColumn = k + 1;
      cell.title = t.entry(index, entry.term, entry.safe);
      cell.children[0].textContent = entry.op === 'put' ? entry.value : entry.op === 'delete' ? t.deleted : `${t.newLeader} ▸`;
      cell.children[1].textContent = entry.op ? entry.key : t.term(entry.term);
      shown.set(id, cell);
      return cell;
    });
    view.shown = shown;
    // Moving a cell in the document would restart its animation.
    if (cells.length !== view.plank.children.length || cells.some((cell, k) => view.plank.children[k] !== cell)) {
      view.plank.replaceChildren(...cells);
    }
  });
  for (const { a, b, line } of links) {
    const cut = state.nodes[a].away !== state.nodes[b].away;
    line.style.display = cut || !state.nodes[a].up || !state.nodes[b].up ? 'none' : '';
  }

  const leads = demo.leader() > 0;
  $('crash-leader').disabled = $('cut-leader').disabled = !leads;
  if (leads && state.nodes[demo.leader() - 1].away) $('cut-leader').disabled = true;
  $('repair').disabled = state.nodes.every(n => n.up && !n.away);
  const r = state.request;
  $('request').textContent = full ? t.full : r ? t.asking[r.op](r) + t.waiting(r, state.waiting) + '.' : t.idle;
}

const good = new Set(['put', 'delete', 'get', 'get-missing', 'delete-missing']);
const bad = new Set(['crash', 'away', 'stepdown']);

function renderFeed() {
  $('feed').replaceChildren(...feed.map(e => {
    const seconds = Math.floor(e.at / 1000);
    const time = el('time', {}, `${Math.floor(seconds / 60)}:${String(seconds % 60).padStart(2, '0')}`);
    return el('li', { class: good.has(e.kind) ? 'good' : bad.has(e.kind) ? 'bad' : '' }, time, el('span', {}, t.events[e.kind](e)));
  }));
}

// Everything together

function update() {
  const frame = JSON.parse(demo.frame());
  if (frame.version !== version) {
    version = frame.version;
    state = JSON.parse(demo.state());
    if (state.events?.length) {
      feed.unshift(...state.events.reverse());
      feed.length = Math.min(feed.length, 9);
      renderFeed();
    }
    if (state.waiting < 19) full = false;
    renderState();
  }
  return frame;
}

let last;
function animate(now) {
  // After a pause in the background the story goes on where it was.
  const elapsed = Math.min(100, now - (last ?? now));
  last = now;
  if (rate > 0) demo.advance(elapsed * rate);
  renderMap(update(), elapsed);
  requestAnimationFrame(animate);
}

function toggle(i) {
  if (state.nodes[i].up) demo.crash(i + 1); else demo.restart(i + 1);
  update();
}

function ask(op) {
  const key = $('key').value.trim();
  if (!key) { $('key').focus(); return; }
  full = !demo.ask(op, key, $('value').value);
  if (op === 'put' && !full && $('value').value === values[suggested % values.length]) {
    $('value').value = values[++suggested % values.length];
  }
  update();
  renderState();
}

function setRate(value) {
  rate = value;
  for (const button of $('speed').children) button.setAttribute('aria-pressed', Number(button.dataset.rate) === rate);
}

$('lang').addEventListener('click', () => {
  lang = lang === 'en' ? 'tr' : 'en';
  try { localStorage.setItem('lang', lang); } catch {}
  translate();
});
$('speed').addEventListener('click', e => { if (e.target.dataset.rate) setRate(Number(e.target.dataset.rate)); });
$('crash-leader').addEventListener('click', () => { demo.crash(demo.leader()); update(); });
$('cut-leader').addEventListener('click', () => {
  // One follower goes with it: two nodes are still no majority.
  const leader = demo.leader();
  const other = state.nodes.find(n => n.up && !n.away && n.id !== leader);
  demo.setAway(leader, true);
  if (other) demo.setAway(other.id, true);
  update();
});
$('repair').addEventListener('click', () => {
  for (const n of state.nodes) { demo.setAway(n.id, false); demo.restart(n.id); }
  update();
});
$('form').addEventListener('submit', e => { e.preventDefault(); ask('put'); });
$('read').addEventListener('click', () => ask('get'));
$('delete').addEventListener('click', () => ask('delete'));
addEventListener('resize', () => { if (state) renderState(); });

translate();
try {
  const go = new Go();
  const { instance } = await WebAssembly.instantiateStreaming(fetch('raft.wasm'), go.importObject);
  go.run(instance);
  demo = globalThis.raftDemo;
  const seed = Number(new URLSearchParams(location.search).get('seed')) || Math.floor(Math.random() * 1e9);
  demo.reset(size, seed);
  // Start with a cluster that has already agreed on something.
  for (const value of ['red', 'orange', 'yellow']) demo.ask('put', 'color', value);
  demo.advance(14000);
  $('key').value = 'color';
  $('value').value = values[0];
  $('loading').hidden = true;
  $('main').hidden = false;
  buildMap();
  state = JSON.parse(demo.state());
  feed.push(...state.events.reverse().slice(0, 9));
  buildRows();
  renderState();
  renderFeed();
  setRate(1);
  requestAnimationFrame(animate);
} catch (error) {
  console.error(error);
  $('loading').textContent = t.failed;
  delete $('loading').dataset.t;
}
