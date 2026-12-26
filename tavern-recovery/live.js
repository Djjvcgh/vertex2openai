// Only watch the pending read of this generation. Never clone the SSE response
// or retain a second transcript. Tavern's stream frames contain cumulative text.
const idle = 12000;

export function watchStream(run, current, onClose) {
    const p = run.processor, signal = p.abortController?.signal;
    if (!signal || signal.aborted || typeof p.generate !== 'function') return;
    const transport = new AbortController();
    const originalFetch = window.fetch, generate = p.generate;
    let pending, timer, checking, hidden, wake = false, closed = false;

    function unhook() {
        if (window.fetch === intercept) window.fetch = originalFetch;
        if (p.generate === wrap) p.generate = generate;
    }

    function close() {
        if (closed) return;
        closed = true;
        unhook();
        clearTimeout(timer);
        document.removeEventListener('visibilitychange', visibilityChanged);
        signal.removeEventListener('abort', stop);
        onClose();
    }

    function stop() {
        pending?.resolve({ stopped: true });
        transport.abort();
        close();
    }

    // One resolver per read. If the original read wins during a status check
    // or download, its identity changes and the stale result cannot be applied.
    async function read(promise, headers = false) {
        if (closed) return { value: await promise };
        try {
            return await new Promise((resolve, reject) => {
                pending = { resolve, headers, due: Date.now() + idle };
                promise.then(value => resolve({ value }), reject);
                // A foreground transition can fall between two iterator reads.
                if (timer === undefined && !hidden) poll();
            });
        } finally {
            pending = undefined;
        }
    }

    // Match exactly one local Tavern POST and remove the hook immediately.
    // Keep the transport separate so a takeover never aborts Tavern's processor.
    async function intercept(input, options) {
        if (closed || window.fetch !== intercept || input !== '/api/backends/chat-completions/generate'
            || options?.signal !== signal || options.method !== 'POST'
            || typeof options.body !== 'string' || !options.body.includes(run.token)) {
            return originalFetch.call(this, input, options);
        }
        unhook();
        clearTimeout(timer);
        timer = undefined;
        hidden = document.hidden;
        document.addEventListener('visibilitychange', visibilityChanged);
        try {
            const combined = AbortSignal.any?.([signal, transport.signal]) ?? transport.signal;
            const request = originalFetch.call(this, input, { ...options, signal: combined });
            const { value, text, stopped } = await read(request, true);
            if (stopped || signal.aborted) throw signal.reason;
            if (text) {
                const chunk = { choices: [{ index: 0, delta: { content: text }, finish_reason: 'stop' }] };
                return new Response('data: ' + JSON.stringify(chunk) + '\n\ndata: [DONE]\n\n',
                    { headers: { 'Content-Type': 'text/event-stream' } });
            }
            if (value.ok && !closed) p.generate = wrap;
            else close();
            return value;
        } catch (error) {
            close();
            throw error;
        }
    }

    function wrap(...args) {
        unhook();
        const source = p.generator;
        p.generator = async function* () {
            const iterator = source.call(this);
            let state;
            try {
                while (!signal.aborted) {
                    const { value, text, stopped } = await read(iterator.next());
                    if (stopped) return;
                    if (text) {
                        if (text !== p.result) yield { text, swipes: [], toolCalls: [], state };
                        return;
                    }
                    if (value.done) return;
                    state = value.value.state;
                    yield value.value;
                }
            } finally {
                p.generator = source;
                close();
                void iterator.return?.().catch(() => {});
            }
        };
        return generate.apply(this, args);
    }

    async function lookup(path) {
        const response = await fetch(run.base + path, {
            method: 'POST', credentials: 'omit', redirect: 'error', cache: 'no-store',
            headers: { 'X-Vertex-Read': run.ticket }, signal: AbortSignal.timeout(5000),
        });
        if (response.status === 202) return null;
        if (response.status !== 200) throw new Error('Reply unavailable');
        return response.json();
    }

    function safe(result) {
        return result?.can_resume === true && !result.clipped && ['ok', 'length'].includes(result.status)
            && (!result.text_tool || run.allowTextTool === true)
            && !p.toolCalls?.length && !p.swipes?.length && !p.images?.length;
    }

    async function check(manual) {
        const turn = pending;
        if (closed || !turn || checking || (!manual && turn.blocked)) return;
        const stale = () => closed || pending !== turn || signal.aborted || p.isStopped || p.isFinished
            || (!manual && document.hidden);
        checking = turn;
        try {
            // While waiting or retrying, poll metadata only. Revalidate both
            // the pending read and the chat after downloading the final text.
            let result = await lookup(manual ? 'recover' : 'status');
            if (stale()) return;
            if (!result) {
                if (manual) toastr.info('中转仍在生成或等待重试，已保留原连接。');
                return;
            }
            if (!safe(result)) {
                turn.blocked = true;
                if (manual) toastr.warning('暂无可安全接续的完整正文，已保留原连接。');
                return;
            }
            if (!manual) {
                if (!await current(turn.headers) || stale()) return;
                result = await lookup('recover');
                if (stale()) return;
            }
            const matches = await current(turn.headers);
            if (stale()) return;
            if (!matches || !safe(result) || typeof result.text !== 'string'
                || !result.text.trim() || !result.text.startsWith(p.result || '')) {
                turn.blocked = true;
                if (manual) toastr.warning('聊天位置或正文已变化，已取消恢复。');
                return;
            }
            turn.resolve({ text: result.text });
            close();
            transport.abort();
            if (result.status === 'length') toastr.warning('已恢复到模型输出上限，内容可能不完整。');
            else if (!manual) globalThis.toastr?.info('中转已完成，已自动恢复本次回复。');
        } catch {
            if (manual && !closed) toastr.warning('无法读取中转缓存，已保留原连接。');
        } finally {
            checking = undefined;
            if (wake && pending && !closed) poll();
        }
    }

    function visibilityChanged() {
        if (hidden === document.hidden) return;
        hidden = document.hidden;
        wake = !hidden;
        poll();
    }

    function poll() {
        clearTimeout(timer);
        timer = undefined;
        if (closed || document.hidden || !pending) return;
        // Share an in-flight check for this read. If it belongs to an older
        // read, its finally block will pick up the foreground request.
        if (wake && checking && checking !== pending) return;
        if (wake) pending.due = 0;
        wake = false;
        const remaining = pending.due - Date.now();
        timer = setTimeout(poll, remaining > 0 ? remaining : 5000);
        if (remaining <= 0) void check(false);
    }

    signal.addEventListener('abort', stop, { once: true });
    // Older hosts may use another request API. Leave those requests untouched.
    timer = setTimeout(close, 5000);
    window.fetch = intercept;
    return { close, resume: () => check(true) };
}
