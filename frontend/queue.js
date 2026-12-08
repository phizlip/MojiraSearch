const byId = id => document.getElementById(id);
let refreshing = false;

function time(value) {
    if (!value) return '';
    const date = new Date(value);
    if (Number.isNaN(date.getTime())) return '';
    const node = document.createElement('time');
    node.dateTime = date.toISOString();
    node.textContent = date.toLocaleString(undefined, {
        year: 'numeric', month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit'
    });
    return node;
}

function issue(row) {
    const link = document.createElement('a');
    link.href = `https://mojira.dev/${encodeURIComponent(row.key)}`;
    link.textContent = row.key;
    link.title = row.summary || '';
    if (row.started_at) link.title += `\nLast attempt: ${new Date(row.started_at).toLocaleString()}\nAttempts: ${row.attempts}`;
    return link;
}

function rows(target, items, columns) {
    const body = byId(target);
    body.replaceChildren();
    for (const item of items) {
        const row = body.insertRow();
        for (const column of columns) {
            const cell = row.insertCell();
            const value = column(item);
            if (value instanceof Node) cell.append(value);
            else cell.textContent = value ?? '';
        }
    }
}

async function refresh() {
    if (refreshing) return;
    refreshing = true;
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), 10000);
    try {
        const response = await fetch('/api/indexing-status', { cache: 'no-store', signal: controller.signal });
        if (!response.ok) throw new Error(`HTTP ${response.status}`);
        const data = await response.json();
        const work = [...data.work.processing, ...data.work.pending, ...data.work.retry];
        const stale = data.worker.state === 'stale';
        rows('queueRows', work, [issue,
            r => r.state === 'processing' ? (stale ? 'Stale' : 'Processing') : r.state === 'retry' ? 'Retry' : 'Pending',
            r => r.reason, r => r.failures, r => time(r.queued_at), r => time(r.retry_at)]);
        rows('recentRows', data.recent, [issue, r => r.reason, r => time(r.indexed_at)]);
        byId('queueTable').hidden = work.length === 0;
        byId('queueError').hidden = true;
    } catch (error) {
        byId('queueError').textContent = error.name === 'AbortError' ? 'Timeout' : error.message;
        byId('queueError').hidden = false;
    } finally {
        clearTimeout(timeout);
        refreshing = false;
    }
}

setInterval(() => { if (!document.hidden) refresh(); }, 15000);
document.addEventListener('visibilitychange', () => { if (!document.hidden) refresh(); });
refresh();
