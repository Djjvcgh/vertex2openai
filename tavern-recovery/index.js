import { eventSource, event_types } from '/scripts/events.js';
import { yaml } from '/lib.js';

// Per page, per generation. Never read the user's key, messages or response.
let active;
const local = ['localhost', '127.0.0.1', '[::1]'];

eventSource.on(event_types.CHAT_COMPLETION_SETTINGS_READY, async data => {
    if (!data.stream || data.chat_completion_source !== 'custom' || !local.includes(location.hostname)) return;
    const run = {};
    active = run;
    try {
        const url = new URL(data.custom_url);
        if (!local.includes(url.hostname) || !['http:', 'https:'].includes(url.protocol)
            || url.username || url.password || !['/v1', '/v1/'].includes(url.pathname)) return;
        run.base = url.origin + '/v1/replies/';
        const response = await fetch(run.base + 'prepare', {
            method: 'POST', credentials: 'omit', redirect: 'error', signal: AbortSignal.timeout(2000),
        });
        if (!response.ok) return;
        const { vertex_run: token } = await response.json();
        if (active !== run || !/^[a-f0-9]{64}$/.test(token)) return;
        const extra = yaml.parse(data.custom_include_headers || '{}') ?? {};
        if (typeof extra !== 'object') return;
        const header = { 'X-Vertex-Run': token };
        data.custom_include_headers = yaml.stringify(Array.isArray(extra) ? [...extra, header] : { ...extra, ...header });
        run.token = token;
    } catch {
        // If the browser cannot reach the stop endpoint, keep cancel-on-close.
        if (active === run) active = undefined;
    }
});

async function notifyStop(run) {
    for (let attempt = 0; attempt < 2; attempt++) {
        try {
            const response = await fetch(run.base + 'stop', {
                method: 'POST', headers: { 'X-Vertex-Run': run.token }, keepalive: true,
                credentials: 'omit', redirect: 'error', signal: AbortSignal.timeout(2000),
            });
            if (response.ok || response.status === 404) return;
        } catch { /* Retry once if the local socket was interrupted. */ }
    }
    globalThis.toastr?.warning('中转未确认停止，请打开中转面板检查后台任务。');
}

function eventSourceStop() {
    const run = active;
    active = undefined;
    if (run?.token) void notifyStop(run);
}
eventSource.on(event_types.GENERATION_STOPPED, eventSourceStop);
eventSource.makeFirst?.(event_types.GENERATION_STOPPED, eventSourceStop);

// SillyTavern may emit ENDED immediately before STOPPED in the same turn.
eventSource.on(event_types.GENERATION_ENDED, () => {
    const finished = active;
    setTimeout(() => { if (active === finished) active = undefined; }, 0);
});
