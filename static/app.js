let jobs = [];
let exploreJobs = [];
let filter = 'all';
let search = '';
let exploreSearch = '';
let sse = null;
let currentPage = 'home';
let userQuota = { used: 0, quota: 30 };

// ── 初始化 ──
document.addEventListener('DOMContentLoaded', () => {
  loadMe();
  loadJobs();
  connectSSE();
});

// ── 頁面切換 ──
function goPage(page) {
  currentPage = page;
  document.querySelectorAll('.page').forEach(p => p.classList.remove('active'));
  document.querySelectorAll('.nav-btn').forEach(b => b.classList.remove('active'));
  document.getElementById('page-' + page).classList.add('active');
  document.querySelector(`.nav-btn[data-page="${page}"]`).classList.add('active');
  if (page === 'explore') loadExplore();
}

// ── SSE ──
function connectSSE() {
  sse = new EventSource('/api/stream');
  sse.onmessage = (e) => {
    let data;
    try {
      data = JSON.parse(e.data);
    } catch (err) {
      // SSE 收到非 JSON（nginx 502 HTML / proxy 錯誤）→ 忽略, 唔好炸 handler
      return;
    }
    if (data.type === 'heartbeat') return;
    if (data.job_id) {
      const idx = jobs.findIndex(j => j.id === data.job_id);
      if (idx >= 0) {
        jobs[idx].status = data.status;
        jobs[idx].stage = data.stage;
        if (data.status === 'done' || data.status === 'error') {
          loadJobs();
          loadMe();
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

// ── 用戶資料 ──
async function loadMe() {
  try {
    const res = await fetch('/api/me');
    const data = await res.json();
    userQuota = { used: data.monthly_used, quota: data.monthly_quota };
    updateQuotaBar();
    updateStats(data.counts);
  } catch (e) {}
}

function updateQuotaBar() {
  const pct = Math.min((userQuota.used / userQuota.quota) * 100, 100);
  const fill = document.getElementById('quota-fill');
  fill.style.width = pct + '%';
  fill.className = 'bar-fill' + (pct > 80 ? ' danger' : pct > 50 ? ' warn' : '');
  document.getElementById('quota-text').textContent = `${userQuota.used}/${userQuota.quota}`;
}

// ── 數據 ──
async function loadJobs() {
  try {
    const url = `/api/jobs?limit=100&status=${filter === 'all' ? '' : filter}&search=${encodeURIComponent(search)}`;
    const res = await fetch(url);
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

// ── 渲染 ──
function render() {
  const list = document.getElementById('result-list');
  if (!jobs.length) {
    list.innerHTML = '<div class="empty">no jobs yet</div>';
    return;
  }
  list.innerHTML = jobs.map(job => cardHTML(job, true)).join('');
}

function cardHTML(job, showActions) {
  const thumb = job.r2_thumb_url
    ? `<img src="${escapeHtml(job.r2_thumb_url)}" alt="" onerror="this.style.display='none';this.parentElement.textContent='&#127909;'">`
    : '&#127909;';
  const summary = job.summary || (job.status === 'processing' ? '&mdash;' : '');
  const stageText = job.status === 'processing' ? ` &bull; ${job.stage}` : '';
  const timeStr = job.completed_at
    ? timeAgo(job.completed_at)
    : (job.started_at ? timeAgo(job.started_at) : timeAgo(job.created_at));
  const etaStr = (job.status === 'queued' || job.status === 'processing') && job.eta
    ? ` &bull; ETA ${etaAgo(job.eta)}` : '';
  const publicBadge = job.is_public ? '<span class="badge" style="background:rgba(74,222,128,.1);color:var(--accent);">public</span>' : '';

  let actions = '';
  if (showActions) {
    if (job.status === 'queued') {
      actions = `
        <button class="icon-btn" onclick="cancelJob(${job.id})" title="cancel">&#10005;</button>
        <button class="icon-btn" onclick="deleteJob(${job.id})" title="delete">&#128465;</button>`;
    } else if (job.status === 'error') {
      actions = `
        <button class="icon-btn" onclick="retryJob(${job.id})" title="retry">&#8635;</button>
        <button class="icon-btn" onclick="deleteJob(${job.id})" title="delete">&#128465;</button>`;
    } else if (job.status === 'processing') {
      actions = `
        <button class="icon-btn" onclick="retryJob(${job.id})" title="重整">&#8635;</button>
        <button class="icon-btn" onclick="deleteJob(${job.id})" title="delete">&#128465;</button>`;
    } else if (job.status === 'done') {
      actions = `
        <a class="icon-btn" href="${escapeHtml(job.url)}" target="_blank" title="open">&#8599;</a>
        <button class="icon-btn" onclick="retryJob(${job.id})" title="re-run">&#8635;</button>
        <button class="icon-btn" onclick="deleteJob(${job.id})" title="delete">&#128465;</button>`;
    }
  }

  const doneClick = job.status === 'done'
    ? `onclick="window.open('/job/${job.id}','_blank')" style="cursor:pointer;"`
    : '';
  return `
    <div class="card" data-id="${job.id}" ${doneClick}>
      <div class="thumb">${thumb}</div>
      <div class="card-body">
        <div class="card-title">${escapeHtml(job.title || job.video_id)}</div>
        <div class="card-meta">
          <span class="badge badge-${job.status}">${job.status}${stageText}</span>
          ${publicBadge}
          <span>${timeStr}</span>
          ${etaStr}
          <span>&bull;</span>
          <span>${escapeHtml(job.channel || 'unknown')}</span>
        </div>
        <div class="card-summary">${escapeHtml(summary)}</div>
        ${job.status === 'done' ? `<div style="margin-top:6px;display:flex;gap:10px;align-items:center;">
          <a href="/job/${job.id}" target="_blank" style="font-size:12px;color:var(--accent);">完整摘要 ↗</a>
          ${showActions ? '' : `<a href="#" onclick="exploreDelete(${job.id});return false;" style="font-size:12px;color:var(--danger);">刪除</a>`}
        </div>` : ''}
        ${job.error_msg ? `<div style="font-size:11px;color:var(--danger);margin-top:4px;">${escapeHtml(job.error_msg)}</div>` : ''}
      </div>
      ${showActions ? `<div class="card-actions">${actions}</div>` : ''}
    </div>
  `;
}

// ── 詳細 Modal（explore 卡片點擊開）──
function openDetail(jobId) {
  const job = exploreJobs.find(j => j.id === jobId);
  if (!job) return;
  const imgs = (() => {
    try { return JSON.parse(job.r2_images || '[]'); } catch (e) { return []; }
  })();
  const frames = imgs.length
    ? `<h3 style="font-size:1rem;margin:14px 0 8px;">截圖</h3><div style="display:grid;grid-template-columns:repeat(auto-fill,minmax(140px,1fr));gap:8px;">${imgs.map(u => `<img src="${escapeHtml(u)}" style="width:100%;border-radius:6px;border:1px solid var(--border);" loading="lazy">`).join('')}</div>`
    : '';
  const md = job.summary_md || job.summary || '';
  document.getElementById('modal-title').innerHTML = escapeHtml(job.title || job.video_id);
  document.getElementById('modal-body').innerHTML = `
    <div style="font-size:12px;color:var(--text-secondary);margin-bottom:10px;">
      ${escapeHtml(job.channel || 'unknown')} &bull; <a href="${escapeHtml(job.url)}" target="_blank" style="color:var(--accent);">原片 ↗</a>
      ${job.r2_thumb_url ? `<br><img src="${escapeHtml(job.r2_thumb_url)}" style="max-width:100%;border-radius:8px;margin-top:8px;border:1px solid var(--border);">` : ''}
    </div>
    <div style="font-size:13px;line-height:1.7;white-space:pre-wrap;">${escapeHtml(md)}</div>
    ${frames}`;
  document.getElementById('detail-modal').style.display = 'flex';
}

function closeDetail() {
  document.getElementById('detail-modal').style.display = 'none';
}

// ── 操作 ──
async function submitBatch() {
  const textarea = document.getElementById('batch-urls');
  const urls = textarea.value.split('\n').map(s => s.trim()).filter(Boolean);
  if (!urls.length) return;
  const isPublic = document.getElementById('batch-public').checked ? 1 : 0;
  const status = document.getElementById('batch-status');
  status.innerHTML = '<span class="spinner"></span> submitting...';
  try {
    const res = await fetch('/api/jobs/batch', {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({urls, is_public: isPublic}),
    });
    const data = await res.json();
    if (!res.ok) throw new Error(data.detail || 'failed');
    showToast(`added ${data.added}, skipped ${data.skipped}`, 'success');
    textarea.value = '';
    loadJobs();
    loadMe();
  } catch (e) {
    showToast(e.message, 'error');
  }
  status.textContent = '';
}

async function submitChannel() {
  const url = document.getElementById('channel-url').value.trim();
  const max = parseInt(document.getElementById('channel-count').value) || 10;
  const isPublic = document.getElementById('channel-public').checked ? 1 : 0;
  if (!url) return;
  const btn = event.target;
  const orig = btn.textContent;
  btn.innerHTML = '<span class="spinner"></span>';
  try {
    const res = await fetch('/api/jobs/channel', {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({channel_url: url, max, is_public: isPublic}),
    });
    const data = await res.json();
    if (!res.ok) throw new Error(data.detail || 'failed');
    showToast(`added ${data.added} from "${data.channel}"`, 'success');
    document.getElementById('channel-url').value = '';
    loadJobs();
    loadMe();
  } catch (e) {
    showToast(e.message, 'error');
  }
  btn.textContent = orig;
}

async function deleteJob(id) {
  if (!confirm('delete this job?')) return;
  const url = `/api/jobs/${id}`;
  await fetch(url, {method: 'DELETE'});
  jobs = jobs.filter(j => j.id !== id);
  render();
}

async function retryJob(id) {
  const url = `/api/jobs/${id}/retry`;
  await fetch(url, {method: 'POST'});
  showToast('retrying...', 'success');
  loadJobs();
}

async function cancelJob(id) {
  await fetch(`/api/jobs/${id}/cancel`, {method: 'POST'});
  loadJobs();
}

// ── 過濾 ──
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

// ── Explore ──
async function loadExplore() {
  try {
    const res = await fetch(`/api/explore?search=${encodeURIComponent(exploreSearch)}&limit=50`);
    const data = await res.json();
    exploreJobs = data.jobs || [];
    const list = document.getElementById('explore-list');
    if (!exploreJobs.length) {
      list.innerHTML = '<div class="empty">no public analyses yet</div>';
      return;
    }
    list.innerHTML = exploreJobs.map(job => cardHTML(job, false)).join('');
  } catch (e) {
    showToast('failed to load explore', 'error');
  }
}

// ── Explore 刪除（密碼保護）──
async function exploreDelete(jobId) {
  const pw = prompt('請輸入刪除密碼:');
  if (!pw) return;
  try {
    const res = await fetch(`/api/explore/${jobId}?password=${encodeURIComponent(pw)}`, {method: 'DELETE'});
    if (res.ok) {
      showToast('已刪除', 'success');
      loadExplore();
    } else {
      const data = await res.json().catch(() => ({}));
      showToast(data.detail || '刪除失敗', 'error');
    }
  } catch (e) {
    showToast('刪除失敗', 'error');
  }
}

let exploreDebounce;
function debounceExplore() {
  clearTimeout(exploreDebounce);
  exploreDebounce = setTimeout(() => {
    exploreSearch = document.getElementById('explore-search').value;
    loadExplore();
  }, 300);
}

// ── 工具 ──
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

function etaAgo(iso) {
  const d = new Date(iso + 'Z');
  const diff = (d - Date.now()) / 1000;
  if (diff <= 0) return 'soon';
  if (diff < 3600) return `~${Math.ceil(diff/60)}m`;
  return `~${Math.ceil(diff/3600)}h`;
}

function showToast(msg, type) {
  const t = document.getElementById('toast');
  t.textContent = msg;
  t.className = `toast ${type} show`;
  setTimeout(() => t.classList.remove('show'), 3000);
}
