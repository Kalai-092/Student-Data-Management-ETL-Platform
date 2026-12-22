const $ = id => document.getElementById(id);
const esc = v => String(v ?? '-').replace(/[&<>"']/g, c => `&#${c.charCodeAt(0)};`);
let page = 1, uploadId = null, busy = false;
async function api(url, options) {
  $('msg').textContent = '';
  try {
    const r = await fetch('/api' + url, options), data = await r.json();
    if (!r.ok) throw new Error(typeof data.detail === 'string' ? data.detail : 'Request was rejected');
    return data;
  } catch (e) { $('msg').textContent = e.message; throw e; }
}
const table = (heads, rows) => rows.length ? `<table><tr>${heads.map(h => `<th>${esc(h)}`).join('')}</tr>${rows.map(r => `<tr>${r.map(v => `<td>${esc(v)}`).join('')}</tr>`).join('')}</table>` : 'No records to show.';
const cards = items => items.map(([k, v]) => `<div>${k}<b>${esc(v)}</b></div>`).join('');
const bars = d => d.map(x => `<div class="bar"><span>${esc(x.label)}</span><i style="width:${100 * x.value / Math.max(...d.map(y => y.value))}%"></i><span>${x.value}</span></div>`).join('') || 'No data yet.';
const quality = r => [['Source records', r.source], ['Duplicates removed', r.duplicates], ['Missing values', r.missing], ['Invalid records', r.invalid], ['Cleaned records', r.cleaned], ['Loaded into MySQL', r.loaded]];

async function dashboard() {
  const s = await api('/dashboard/stats'), r = s.report, l = s.last_run;
  $('cards').innerHTML = cards([['Total students', s.total], ['Processed in last run', r.loaded], ['Duplicates removed', r.duplicates], ['Missing values handled', r.missing], ['Last run status', l?.state], ['Last run time', l && new Date(l.start_date || l.run_after).toLocaleString()], ['Pipeline', s.airflow_error ? 'Unreachable' : 'Connected']]);
  $('courses').innerHTML = bars(s.courses); $('marks').innerHTML = bars(s.marks);
  const chosen = $('course').value;
  $('course').innerHTML = '<option value="">All courses</option>' + s.courses.map(c => `<option>${esc(c.label)}</option>`).join('');
  $('course').value = chosen;
}
async function students() {
  const q = new URLSearchParams({page, search: $('search').value, course: $('course').value, sort: $('sort').value, order: $('order').value});
  const d = await api('/students?' + q), keys = ['student_id', 'name', 'age', 'email', 'course', 'marks', 'loaded_at'];
  $('table').innerHTML = table(['ID', 'Name', 'Age', 'Email', 'Course', 'Marks', 'Loaded'], d.items.map(s => keys.map(k => s[k])));
  $('page').textContent = `Page ${page} of ${Math.max(1, Math.ceil(d.total / 10))}`;
  $('prev').disabled = page === 1; $('next').disabled = page * 10 >= d.total;
}
const steps = (tasks = []) => $('steps').innerHTML = ['extract_data', 'transform_data', 'load_to_mysql', 'verify_records'].map(id => {
  const t = tasks.find(x => x.task_id === id);
  return `<li class="${esc(t?.state)}"><b>${id}</b><br>${esc(t?.state || 'not started')}<br>${t?.duration ? t.duration.toFixed(1) + ' s' : ''}</li>`;
}).join('');
async function poll(id) {
  try {
    const q = encodeURIComponent(id), [s, t] = await Promise.all([api('/etl/status/' + q), api('/etl/tasks/' + q)]);
    steps(t);
    $('run-info').innerHTML = `<p>Run ${esc(id)}: <b>${esc(s.state)}</b> ${s.error ? esc(s.error) : ''}</p><div class="cards">${cards(quality(s.report))}</div>`;
    if (['success', 'failed'].includes(s.state)) { busy = false; $('run').disabled = false; return; }
  } catch { /* message is shown; try again */ }
  setTimeout(() => poll(id), 3000);
}
$('send').onclick = async () => {
  const f = $('file').files[0];
  if (!f) return $('msg').textContent = 'Choose a CSV file first.';
  const body = new FormData(); body.append('file', f);
  uploadId = null; $('run').disabled = true;
  const d = await api('/upload', {method: 'POST', body});
  uploadId = d.upload_id; $('run').disabled = busy;
  $('preview').innerHTML = `<p>${esc(f.name)}: ${d.total} rows, columns valid.</p>` + table(d.columns, d.rows);
};
$('file').onchange = () => { uploadId = null; $('run').disabled = true; $('preview').textContent = 'Selected: ' + $('file').files[0]?.name; };
$('run').onclick = async () => {
  if (!confirm('Run the ETL pipeline? Matching student IDs in MySQL will be updated.')) return;
  busy = true; $('run').disabled = true;
  try {
    const d = await api('/etl/trigger', {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({upload_id: uploadId})});
    location.hash = 'pipeline'; poll(d.dag_run_id);
  } catch { busy = false; $('run').disabled = false; }
};
for (const id of ['search', 'course', 'sort', 'order']) $(id).oninput = () => { page = 1; students(); };
$('refresh').onclick = students;
$('prev').onclick = () => { page--; students(); };
$('next').onclick = () => { page++; students(); };
async function show() {
  const name = location.hash.slice(1) || 'dashboard';
  document.querySelectorAll('section').forEach(s => s.classList.toggle('on', s.id === name));
  document.querySelectorAll('nav a').forEach(a => a.classList.toggle('on', a.hash === '#' + name));
  $('title').textContent = document.querySelector('nav a.on')?.textContent;
  if (name === 'dashboard') await dashboard();
  if (name === 'students') { await dashboard(); await students(); }
  if (name === 'quality') $('report').innerHTML = cards(quality(await api('/etl/quality-report')));
}
window.onhashchange = show;
steps(); show();
api('/health').then(() => $('health').textContent = 'Database connected').catch(() => $('health').textContent = 'Database offline');
