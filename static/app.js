let jobs = [];
let filter = 'all';
let search = '';
let sse = null;

document.addEventListener('DOMContentLoaded', () => {
  loadJobs();
  connectSSE();
});

function connectSSE() {
  sse = new EventSource('/api/stream');
  sse.onmessage = (e) => {
    const data = JSON.parse(e.data);
    if (data.type === 'heartbeat') return;
    if (data.job_id) {
      const idx = jobs.findIndex(j => j.id === data.job_id);
      if (idx >= 0) {
        jobs[idx].status = data.status;
        jobs[idx].stage = data.stage;
        if (data.status === 'done' || data.status === 'error') {
          loadJobs();
          return;
        }
      }
      updateQueueBar();
      render();
    }
  };
  sse.onerror = () => {
    setTimeout(connectSSE, 3000);
  };
}

async function loadJobs() {
  try {
    const res = await fetch(`/api/jobs?limit=100&status=${filter === 'all' ? '' : filter}&search=${encodeURIComponent(search)}`);
    const data = await res.json();
    jobs = data.jobs || [];
    updateStats(data.counts);
    updateQueueBar();
    render();
  } catch (e) {
    showToast('failed to load jobs', 'error');
  }
}

function updateStats(counts) {
  document.getElementById('stat-queue').textContent = (counts.queued || 0) + (counts.processing || 0);
  document.getElementById('stat-done').textContent = counts.done || 0;
  document.getElementById('stat-error').textContent = counts.error || 0;
}

function updateQueueBar() {
  const processing = jobs.find(j => j.status === 'processing');
  const queued = jobs.filter(j => j.status === 'queued').length;
  const dot = document.getElementById('queue-dot');
  const text = document.getElementById('queue-text');
  const detail = document.getElementById('queue-detail');
  const stage = document.getElementById('queue-stage');

  if (processing) {
    dot.className = 'dot dot-processing';
    text.textContent = 'processing';
    detail.textContent = processing.title || processing.video_id;
    stage.textContent = processing.stage || '';
  } else if (queued > 0) {
    dot.className = 'dot dot-queue';
    text.textContent = `${queued} queued`;
    detail.textContent = '';
    stage.textContent = '';
  } else {
    dot.className = 'dot dot-done';
    text.textContent = 'idle';
    detail.textContent = '';
    stage.textContent = '';
  }
}

function render() {
  const list = document.getElementById('result-list');
  if (!jobs.length) {
    list.innerHTML = '<div class="empty">no jobs yet</div>';
    return;
  }
  list.innerHTML = jobs.map(job => cardHTML(job)).join('');
}

function cardHTML(job) {
  const thumb = job.r2_thumb_url
    ? `<img src="${escapeHtml(job.r2_thumb_url)}" alt="" onerror="this.style.display='none';this.parentElement.textContent='&#127909;'">`
    : '&#127909;';
  const summary = job.summary || (job.status === 'processing' ? '&mdash;' : '');
  const stageText = job.status === 'processing' ? ` &bull; ${job.stage}` : '';
  const timeStr = job.completed_at
    ? timeAgo(job.completed_at)
    : (job.started_at ? timeAgo(job.started_at) : timeAgo(job.created_at));

  let actions = '';
  if (job.status === 'queued') {
    actions = `<button class="icon-btn" onclick="cancelJob(${job.id})" title="cancel">&#10005;</button>`;
  } else if (job.status === 'error') {
    actions = `
      <button class="icon-btn" onclick="retryJob(${job.id})" title="retry">&#8635;</button>
      <button class="icon-btn" onclick="deleteJob(${job.id})" title="delete">&#128465;</button>`;
  } else if (job.status === 'done') {
    actions = `
      <a class="icon-btn" href="${escapeHtml(job.url)}" target="_blank" title="open">&#8599;</a>
      <button class="icon-btn" onclick="retryJob(${job.id})" title="re-run">&#8635;</button>
      <button class="icon-btn" onclick="deleteJob(${job.id})" title="delete">&#128465;</button>`;
  }

  return `
    <div class="card" data-id="${job.id}">
      <div class="thumb">${thumb}</div>
      <div class="card-body">
        <div class="card-title">${escapeHtml(job.title || job.video_id)}</div>
        <div class="card-meta">
          <span class="badge badge-${job.status}">${job.status}${stageText}</span>
          <span>${timeStr}</span>
          <span>&bull;</span>
          <span>${escapeHtml(job.channel || 'unknown')}</span>
        </div>
        <div class="card-summary">${escapeHtml(summary)}</div>
        ${job.error_msg ? `<div style="font-size:11px;color:var(--danger);margin-top:4px;">${escapeHtml(job.error_msg)}</div>` : ''}
      </div>
      <div class="card-actions">${actions}</div>
    </div>
  `;
}

async function submitBatch() {
  const textarea = document.getElementById('batch-urls');
  const urls = textarea.value.split('\n').map(s => s.trim()).filter(Boolean);
  if (!urls.length) return;
  const status = document.getElementById('batch-status');
  status.innerHTML = '<span class="spinner"></span> submitting...';
  try {
    const res = await fetch('/api/jobs/batch', {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({urls}),
    });
    const data = await res.json();
    if (!res.ok) throw new Error(data.detail || 'failed');
    showToast(`added ${data.added}, skipped ${data.skipped}`, 'success');
    textarea.value = '';
    loadJobs();
  } catch (e) {
    showToast(e.message, 'error');
  }
  status.textContent = '';
}

async function submitChannel() {
  const url = document.getElementById('channel-url').value.trim();
  const max = parseInt(document.getElementById('channel-count').value) || 10;
  if (!url) return;
  const btn = event.target;
  const orig = btn.textContent;
  btn.innerHTML = '<span class="spinner"></span>';
  try {
    const res = await fetch('/api/jobs/channel', {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({channel_url: url, max}),
    });
    const data = await res.json();
    if (!res.ok) throw new Error(data.detail || 'failed');
    showToast(`added ${data.added} from "${data.channel}"`, 'success');
    document.getElementById('channel-url').value = '';
    loadJobs();
  } catch (e) {
    showToast(e.message, 'error');
  }
  btn.textContent = orig;
}

async function deleteJob(id) {
  if (!confirm('delete this job?')) return;
  await fetch(`/api/jobs/${id}`, {method: 'DELETE'});
  jobs = jobs.filter(j => j.id !== id);
  render();
}

async function retryJob(id) {
  await fetch(`/api/jobs/${id}/retry`, {method: 'POST'});
  showToast('retrying...', 'success');
  loadJobs();
}

async function cancelJob(id) {
  await fetch(`/api/jobs/${id}/cancel`, {method: 'POST'});
  loadJobs();
}

function setFilter(el) {
  document.querySelectorAll('.chip').forEach(c => c.classList.remove('active'));
  el.classList.add('active');
  filter = el.dataset.filter;
  loadJobs();
}

let debounceTimer;
function debounceRender() {
  clearTimeout(debounceTimer);
  debounceTimer = setTimeout(() => {
    search = document.getElementById('search-input').value;
    loadJobs();
  }, 300);
}

function escapeHtml(s) {
  if (!s) return '';
  return s.replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');
}

function timeAgo(iso) {
  const d = new Date(iso + 'Z');
  const diff = (Date.now() - d) / 1000;
  if (diff < 60) return 'just now';
  if (diff < 3600) return `${Math.floor(diff/60)}m ago`;
  if (diff < 86400) return `${Math.floor(diff/3600)}h ago`;
  return `${Math.floor(diff/86400)}d ago`;
}

function showToast(msg, type) {
  const t = document.getElementById('toast');
  t.textContent = msg;
  t.className = `toast ${type} show`;
  setTimeout(() => t.classList.remove('show'), 3000);
}
