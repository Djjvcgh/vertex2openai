import { eventSource, event_types } from '/scripts/events.js';
import { yaml } from '/lib.js';

// Keep stop handling available even if this Tavern version lacks the editing API.
const restore = import('./restore.js').catch(() => {
    console.warn('Vertex 中转未加载找回按钮，请检查扩展版本。');
});
let active;
const local = ['localhost', '127.0.0.1', '[::1]'];

eventSource.on(event_types.CHAT_COMPLETION_SETTINGS_READY, async data => {
    if (!data.stream || data.chat_completion_source !== 'custom' || !local.includes(location.hostname)) return;
    const run = { processor: globalThis.SillyTavern?.getContext?.().streamingProcessor };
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
        const { vertex_run: token, vertex_read: ticket } = await response.json();
        if (active !== run || !/^[a-f0-9]{64}$/.test(token)) return;
        const extra = yaml.parse(data.custom_include_headers || '{}') ?? {};
        if (typeof extra !== 'object') return;
        const header = { 'X-Vertex-Run': token };
        data.custom_include_headers = yaml.stringify(Array.isArray(extra) ? [...extra, header] : { ...extra, ...header });
        run.token = token;
        // A text envelope can only be transparent when it was added downstream
        // of Tavern. Never turn one of Tavern's own function calls into prose.
        run.allowTextTool = !data.tools?.length && !data.functions?.length && !data.function_call
            && (!data.tool_choice || data.tool_choice === 'auto') && !data.json_schema && !data.response_format;
        if (/^[a-f0-9]{64}$/.test(ticket)) {
            run.ticket = ticket;
            try {
                const ui = await restore;
                if (active === run) await ui?.remember(run, () => active === run);
            } catch {
                console.warn('本次无法记录回复位置，仍可在中转面板查看。');
            }
        }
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
            if (response.status === 200 && (await response.json()).status === 'completed') {
                globalThis.toastr?.info('中转已结束，缓存已保留，可在原聊天点「找回回复」。');
                return;
            }
            if (response.status === 204 || response.status === 404) {
                if (run.ticket) (await restore)?.forget(run.ticket);
                return;
            }
        } catch { /* Retry once if the local socket was interrupted. */ }
    }
    globalThis.toastr?.warning('中转未确认停止，请打开中转面板检查后台任务。');
}

function eventSourceStop() {
    const run = active;
    active = undefined;
    run?.live?.close();
    if (run?.token) {
        void notifyStop(run);
    }
}
eventSource.on(event_types.GENERATION_STOPPED, eventSourceStop);
eventSource.makeFirst?.(event_types.GENERATION_STOPPED, eventSourceStop);

// SillyTavern may emit ENDED immediately before STOPPED in the same turn.
eventSource.on(event_types.GENERATION_ENDED, () => {
    const finished = active;
    finished?.live?.close();
    const p = finished?.processor;
    if (finished?.ticket && p?.isFinished && !p.isStopped && !p.abortController?.signal.aborted) {
        void restore.then(ui => ui?.received(finished.ticket));
    }
    setTimeout(() => { if (active === finished) active = undefined; }, 0);
});
