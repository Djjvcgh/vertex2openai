import { eventSource, event_types as events } from '/scripts/events.js';
import { getCurrentUserHandle } from '/scripts/user.js';
import { cleanUpMessage, isGenerating } from '/script.js';

const context = () => globalThis.SillyTavern.getContext();
const key = 'vertex-recovery.v1';
const stale = 60 * 60 * 1000;
const button = document.createElement('button');
button.type = 'button';
button.className = 'menu_button';
button.style.cssText = 'display:none;align-items:center;justify-content:center;flex:0 0 100%;margin:4px auto;min-height:34px;padding:5px';
button.id = 'vertex-recover';
let epoch = 0, display = 0, previous, busy = false, purgeTimer;

// Never store prompts, replies or the relay API key. Each read ticket grants
// access to a single generation, only from this origin, until the relay expires it.
function entries() {
    try {
        const rows = JSON.parse(localStorage.getItem(key) || '[]');
        return rows.filter(r => r.at > Date.now() - stale);
    } catch { return []; }
}

function store(rows) {
    clearTimeout(purgeTimer);
    if (!rows.length) {
        localStorage.removeItem(key);
        return;
    }
    localStorage.setItem(key, JSON.stringify(rows));
    purgeTimer = setTimeout(() => { store(entries()); void refresh(); }, Math.max(100, rows.at(-1).at + stale - Date.now()));
}

async function digest(value) {
    const bytes = new TextEncoder().encode(JSON.stringify(value));
    const hash = await crypto.subtle.digest('SHA-256', bytes);
    return Array.from(new Uint8Array(hash), b => b.toString(16).padStart(2, '0')).join('');
}

function room(c) {
    const id = c.getCurrentChatId();
    if (!id) return null;
    const owner = c.groupId ? ['group', c.groupId] : ['character', c.characters[c.characterId]?.avatar];
    if (!owner[1]) return null;
    return JSON.stringify([getCurrentUserHandle(), owner, id, c.chatMetadata?.integrity]);
}

function anchor(m) {
    return m ? [!!m.is_user, !!m.is_system, m.name, m.send_date, m.mes, m.swipe_id ?? 0] : null;
}

function isReply(m) {
    return m && !m.is_user && !m.is_system && typeof m.mes === 'string';
}

// Regenerate removes the old reply before CHAT_COMPLETION_SETTINGS_READY.
eventSource.on(events.GENERATION_STARTED, async (type, options, dryRun) => {
    if (dryRun || type === 'quiet') return;
    epoch++;
    button.style.display = 'none';
    const last = context().chat.at(-1);
    previous = type === 'regenerate' && isReply(last) ? await digest(anchor(last)) : null;
});

export async function remember(run, stillActive) {
    const c = context(), processor = c.streamingProcessor, identity = room(c);
    if (!processor || processor !== run.processor || !identity || ['impersonate', 'quiet'].includes(processor.type)) return;
    const mode = processor.type || 'normal';
    const index = c.chat.length - Number(mode === 'swipe' || mode === 'continue');
    const target = c.chat[index], source = c.characters[c.characterId];
    if (!source?.avatar || index < 0 || (index < c.chat.length && !isReply(target))) return;
    // Continue may get an invalid timer when Tavern subtracts reloaded ISO dates.
    const at = Date.now(), timer = +new Date(processor.timeStarted);
    const started = Number.isFinite(timer) ? timer : at;
    const parent = anchor(c.chat[index - 1]);
    const row = {
        at, started, mode, index, base: run.base, ticket: run.ticket,
        room: await digest(identity), speaker: await digest(source.avatar),
        parent: await digest(parent),
    };
    if (mode === 'continue') {
        row.length = target.mes.length;
        row.prefix = await digest(target.mes);
        row.swipe = target.swipe_id ?? 0;
    } else if (mode === 'swipe') {
        row.swipe = target.swipes.length;
        row.variants = await digest(target.swipes);
    } else if (mode === 'regenerate') {
        row.previous = previous;
    }
    if (!stillActive() || identity !== room(context())) return;
    // Once a new generation starts in this slot, never fall back to a stale one.
    store([row, ...entries().filter(r => r.room !== row.room || r.index !== index)].slice(0, 6));
}

export function forget(ticket) {
    store(entries().filter(r => r.ticket !== ticket));
    void refresh();
}

// Keep the ticket usable after reload if Tavern couldn't persist the reply.
export function received(ticket) {
    const rows = entries(), row = rows.find(r => r.ticket === ticket);
    if (row) {
        row.received = true;
        store(rows);
    }
}

async function currentEntry(c) {
    const identity = room(c);
    if (!identity) return;
    const id = await digest(identity);
    const row = entries().find(r => r.room === id);
    if (!row || c.chat.length < row.index || c.chat.length > row.index + 1) return;
    if (row.parent !== await digest(anchor(c.chat[row.index - 1]))) return;
    return row;
}

function editing() {
    return isGenerating() || !!document.querySelector('#curEditTextarea, #chat .edit_textarea');
}

async function refresh() {
    if (busy) return;
    const version = ++display;
    button.style.display = 'none';
    if (!button.isConnected) document.querySelector('#send_form')?.prepend(button);
    if (editing()) return;
    const c = context(), row = await currentEntry(c);
    if (!row || version !== display || busy || editing()) return;
    const m = c.chat[row.index];
    if (row.received && m && (+new Date(m.gen_started) === row.started
        || m.swipe_info?.some(info => +new Date(info?.gen_started) === row.started)
        || (row.mode === 'continue' && m.mes.length > row.length))) return;
    button.textContent = '↶  找回回复';
    button.style.display = 'flex';
}

class RecoveryError extends Error {}
function blocked(message) { throw new RecoveryError(message); }

async function fetchReply(row, check) {
    const url = new URL(row.base + 'recover');
    if (!['localhost', '127.0.0.1', '[::1]'].includes(url.hostname) || !['http:', 'https:'].includes(url.protocol)) {
        blocked('中转地址已变化，请重新生成。');
    }
    for (;;) {
        check();
        const res = await fetch(url, {
            method: 'POST', credentials: 'omit', redirect: 'error', cache: 'no-store',
            headers: { 'X-Vertex-Read': row.ticket }, signal: AbortSignal.timeout(6000),
        });
        check();
        if (res.status === 404) {
            forget(row.ticket);
            blocked('回复已过期、已停止或没有可找回的正文。');
        }
        if (res.status === 200) return res.json();
        if (res.status !== 202) blocked('中转暂时无法读取回复，请检查连接。');
        button.textContent = '后台生成中 · 完成后自动补回';
        await new Promise(resolve => setTimeout(resolve, 2000));
    }
}

async function plan(c, row, result) {
    const m = c.chat[row.index], continuing = row.mode === 'continue';
    const changed = '原消息或回复版本已变化，已保留现有聊天。';
    if (m && !isReply(m)) blocked(changed);
    const candidates = c.groupId
        ? c.characters.filter(x => c.groups.find(g => g.id == c.groupId)?.members.includes(x.avatar))
        : [c.characters[c.characterId]];
    let speaker;
    for (const ch of candidates) {
        if (ch && await digest(ch.avatar) === row.speaker) { speaker = ch; break; }
    }
    if (!speaker || (m && c.groupId && m.original_avatar !== speaker.avatar)) blocked(changed);
    let base = '', variant = false;
    const same = m && +new Date(m.gen_started) === row.started;
    if (continuing) {
        base = m?.mes.slice(0, row.length);
        if (!m || (m.swipe_id ?? 0) !== row.swipe || await digest(base) !== row.prefix) blocked(changed);
    } else if (row.mode === 'swipe') {
        if (!m?.swipes || await digest(m.swipes.slice(0, row.swipe)) !== row.variants) blocked(changed);
        variant = m.swipes.length === row.swipe && m.swipe_id === row.swipe - 1 && m.swipes[m.swipe_id] === m.mes;
        if (!variant && (m.swipe_id !== row.swipe || !same)) blocked(changed);
    } else if (m && row.previous && await digest(anchor(m)) === row.previous) {
        variant = true;
    }
    const text = cleanUpMessage({ getMessage: base + result.text, isImpersonate: false,
        isContinue: continuing, displayIncompleteSentences: true });
    if (!text.trim()) blocked('没有可以补回的正文。');
    if (m?.mes === text || m?.swipes?.includes(text)) return null;
    if (m && !variant && !(continuing && m.mes === base)) {
        const prefix = m.mes.trimEnd();
        if (row.received || !same || (prefix && prefix !== '...' && !text.startsWith(prefix))) blocked(changed);
    }
    if (continuing && !text.startsWith(base)) blocked(changed);
    const now = Date.now();
    const msg = m ? structuredClone(m) : { name: speaker.name, is_user: false, is_system: false, title: '' };
    if (!m && c.groupId) {
        msg.original_avatar = speaker.avatar;
        msg.force_avatar = c.getThumbnailUrl('avatar', speaker.avatar);
    }
    if (variant) {
        msg.swipes ??= [m.mes];
        msg.swipe_info ??= [{ send_date: m.send_date, extra: structuredClone(m.extra || {}) }];
        msg.swipe_id = msg.swipes.length;
    }
    msg.mes = text;
    msg.gen_started = row.started;
    msg.gen_finished = now;
    msg.send_date = variant || !m ? new Date(now).toISOString() : m.send_date;
    msg.extra = { ...(variant ? {} : msg.extra), api: 'custom', model: result.model };
    delete msg.extra.token_count;
    delete msg.extra.display_text;
    msg.swipe_id ??= 0;
    msg.swipes ??= [];
    msg.swipe_info ??= [];
    msg.swipes[msg.swipe_id] = text;
    msg.swipe_info[msg.swipe_id] = { send_date: msg.send_date, gen_started: msg.gen_started,
        gen_finished: msg.gen_finished, extra: structuredClone(msg.extra) };
    return msg;
}

async function recover() {
    if (busy) return;
    busy = true;
    button.disabled = true;
    button.textContent = '正在找回…';
    try {
        const c = context(), identity = room(c), generation = epoch;
        if (editing()) blocked('请先结束生成或保存正在编辑的消息。');
        const row = await currentEntry(c);
        if (!row) blocked('当前对话末尾没有匹配的缓存。');
        button.style.display = 'flex';
        const old = c.chat[row.index], parent = c.chat[row.index - 1];
        const parentText = parent?.mes, parentSwipe = parent?.swipe_id;
        const oldText = old?.mes, oldSwipe = old?.swipe_id, variants = old?.swipes?.length;
        const check = () => {
            const live = context();
            if (epoch !== generation || identity !== room(live) || live.chat !== c.chat || editing()
                || !entries().some(r => r.ticket === row.ticket)
                || c.chat[row.index] !== old || c.chat[row.index - 1] !== parent
                || parent?.mes !== parentText || parent?.swipe_id !== parentSwipe
                || old?.mes !== oldText || old?.swipe_id !== oldSwipe || old?.swipes?.length !== variants
                || c.chat.length > row.index + 1) blocked('聊天已变化，已取消补回。');
        };
        const result = await fetchReply(row, check);
        check();
        const msg = await plan(c, row, result);
        check();
        if (!msg) {
            received(row.ticket);
            return toastr.info('这条回复已经在聊天里。');
        }
        c.chat[row.index] = msg;
        try {
            if (old) c.addOneMessage(msg, { type: 'swipe', forceId: row.index });
            else c.addOneMessage(msg);
            await c.saveChat();
        } catch {
            if (room(context()) === identity && c.chat[row.index] === msg) {
                if (old) c.chat[row.index] = old;
                else c.chat.pop();
                await c.reloadCurrentChat();
            }
            blocked('聊天保存失败，请重试。');
        }
        received(row.ticket);
        if (identity !== room(context()) || c.chat[row.index] !== msg) return;
        c.swipe?.refresh?.();
        c.scrollChatToBottom();
        await eventSource.emit(old ? events.MESSAGE_UPDATED : events.CHARACTER_MESSAGE_RENDERED, row.index);
        if (result.clipped || result.status !== 'ok') toastr.warning('已补回缓存中的部分内容，回复未完整。');
        else toastr.success('已找回回复并补入当前聊天。');
    } catch (err) {
        toastr.warning(err instanceof RecoveryError ? err.message : '无法找回，请检查本机中转。');
    } finally {
        busy = false;
        button.disabled = false;
        void refresh();
    }
}

button.addEventListener('click', recover);
eventSource.on(events.APP_READY, () => {
    store(entries());
    const menu = document.getElementById('extensionsMenu');
    if (menu && !document.getElementById('vertex-recover-menu')) {
        const item = document.createElement('button');
        item.type = 'button';
        item.id = 'vertex-recover-menu';
        item.className = 'list-group-item flex-container flexGap5 interactable';
        item.textContent = '↶  找回回复';
        item.onclick = recover;
        menu.append(item);
    }
    void refresh();
});
eventSource.on(events.CHAT_CHANGED, () => { epoch++; button.style.display = 'none'; void refresh(); });
eventSource.on(events.MESSAGE_EDITED, async index => {
    epoch++;
    const row = await currentEntry(context());
    if (row?.index === Number(index)) forget(row.ticket);
    else void refresh();
});
eventSource.on(events.GENERATION_ENDED, () => setTimeout(refresh, 0));
window.addEventListener('storage', event => { if (event.key === key) void refresh(); });
