import { eventSource, event_types as events } from '/scripts/events.js';
import { getCurrentUserHandle } from '/scripts/user.js';
import { cleanUpMessage, isGenerating } from '/script.js';
import { watchStream } from './live.js';

const context = () => globalThis.SillyTavern.getContext();
const key = 'vertex-recovery.v1';
const stale = 60 * 60 * 1000;
const button = document.createElement('button');
button.type = 'button';
button.className = 'menu_button';
button.style.cssText = 'display:none;align-items:center;justify-content:center;flex:0 0 100%;margin:4px auto;min-height:34px;padding:5px';
button.id = 'vertex-recover';
let epoch = 0, display = 0, previous, busy = false, purgeTimer;
let pending, live, lastReceive = 0;

// Tavern also emits MESSAGE_RECEIVED on streaming errors, even when ENDED
// reports failure. Record that separately from a successfully delivered reply.
function trackReceive(index) {
    lastReceive = Date.now();
    if (!pending || pending.index !== Number(index)) return;
    const m = context().chat[index];
    if (!isReply(m) || +new Date(m.gen_started) !== pending.started || !m.mes.trim() || m.mes === '...') return;
    const rows = entries(), row = rows.find(r => r.ticket === pending.ticket);
    pending = undefined;
    if (row) {
        row.notified = true;
        store(rows);
    }
}
eventSource.on(events.MESSAGE_RECEIVED, trackReceive);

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
    pending = undefined;
    epoch++;
    button.style.display = 'none';
    const last = context().chat.at(-1);
    previous = type === 'regenerate' && isReply(last) ? await digest(anchor(last)) : null;
});

export async function remember(run, stillActive) {
    const c = context(), processor = c.streamingProcessor, identity = room(c);
    const generation = epoch;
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
    if (!stillActive() || generation !== epoch || identity !== room(context())) return;
    // Once a new generation starts in this slot, never fall back to a stale one.
    store([row, ...entries().filter(r => r.room !== row.room || r.index !== index)].slice(0, 6));
    pending = { ticket: row.ticket, index, started };
    eventSource.makeFirst?.(events.MESSAGE_RECEIVED, trackReceive);
    live?.close();
    const chat = c.chat;
    const current = async headers => {
        const match = await currentEntry(context());
        const now = context(), m = now.chat[index];
        if (!stillActive() || generation !== epoch || now.streamingProcessor !== processor
            || now.chat !== chat || identity !== room(now) || match?.ticket !== row.ticket
            || match.received || match.applied || match.notified || !isGenerating()
            || document.querySelector('#curEditTextarea, #chat .edit_textarea')) return false;
        if (headers) return m === target && (!target || (mode === 'continue'
            ? (m.swipe_id ?? 0) === row.swipe : m.swipes?.length === row.swipe));
        return processor.messageId === index && isReply(m) && +new Date(m.gen_started) === started
            && (m.swipe_id ?? 0) === (row.swipe ?? 0);
    };
    live = watchStream(run, current, visible => {
        display++;
        if (!button.isConnected) document.querySelector('#send_form')?.prepend(button);
        button.textContent = '回复已生成 · 点击恢复';
        button.style.display = visible ? 'flex' : 'none';
    }, () => {
        if (live === run.live) live = undefined;
        run.live = undefined;
    });
    run.live = live;
}

export function forget(ticket) {
    if (pending?.ticket === ticket) pending = undefined;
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

function delivered(row, m) {
    return row.applied || (row.received && m && (+new Date(m.gen_started) === row.started
        || m.swipe_info?.some(info => +new Date(info?.gen_started) === row.started)
        || (row.mode === 'continue' && m.mes.length > row.length)));
}

async function refresh() {
    if (busy || live?.visible) return;
    const version = ++display;
    button.style.display = 'none';
    if (!button.isConnected) document.querySelector('#send_form')?.prepend(button);
    if (editing()) return;
    const c = context(), row = await currentEntry(c);
    if (!row || version !== display || busy || editing()) return;
    if (delivered(row, c.chat[row.index])) return;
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

// MVU can append this display marker during MESSAGE_RECEIVED, after the
// relay cached the original text. Ignore only the trailing marker for matching.
function body(text) {
    return text?.trimEnd().replace(/<StatusPlaceHolderImpl\/>$/, '').trimEnd();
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
        isContinue: continuing, displayIncompleteSentences: result.clipped || result.status !== 'ok' });
    if (!text.trim()) blocked('没有可以补回的正文。');
    const comparable = body(text);
    if (m && (body(m.mes) === comparable || m.swipes?.some(s => body(s) === comparable))) return null;
    if (m && !variant && !(continuing && m.mes === base)) {
        const prefix = body(m.mes);
        if (row.received || !same || (prefix && prefix !== '...' && !text.startsWith(prefix))) blocked(changed);
    }
    if (continuing && !text.startsWith(base)) blocked(changed);
    const now = Date.now();
    // A single swipe can carry a large MVU state. Keep existing variables in
    // place and copy only the arrays we edit before committing the message.
    const msg = m ? { ...m, swipes: m.swipes?.slice(), swipe_info: m.swipe_info?.slice() }
        : { name: speaker.name, is_user: false, is_system: false, title: '' };
    if (!m && c.groupId) {
        msg.original_avatar = speaker.avatar;
        msg.force_avatar = c.getThumbnailUrl('avatar', speaker.avatar);
    }
    if (variant) {
        msg.swipes ??= [m.mes];
        msg.swipe_info ??= [{ send_date: m.send_date, extra: structuredClone(m.extra || {}) }];
        msg.swipe_id = msg.swipes.length;
    }
    // If a previous receive already added the status bar, keep it when
    // extending a partial reply without replaying the variable handlers.
    const slot = m?.swipe_id ?? 0;
    const partial = m && !variant && m.mes.trim() && m.mes !== '...' && !(continuing && m.mes === base);
    const processed = partial && (row.notified || (!continuing &&
        (m.is_ejs_processed?.[slot] || m.variables?.[slot]?.stat_data)));
    msg.mes = processed && m.mes.trimEnd().endsWith('<StatusPlaceHolderImpl/>')
        && !text.includes('<StatusPlaceHolderImpl/>') ? text + '\n\n<StatusPlaceHolderImpl/>' : text;
    msg.gen_started = row.started;
    msg.gen_finished = now;
    msg.send_date = variant || !m ? new Date(now).toISOString() : m.send_date;
    msg.extra = { ...(variant ? {} : msg.extra), api: 'custom', model: result.model };
    delete msg.extra.token_count;
    delete msg.extra.display_text;
    msg.swipe_id ??= 0;
    msg.swipes ??= [];
    msg.swipe_info ??= [];
    msg.swipes[msg.swipe_id] = msg.mes;
    msg.swipe_info[msg.swipe_id] = { send_date: msg.send_date, gen_started: msg.gen_started,
        gen_finished: msg.gen_finished, extra: structuredClone(msg.extra) };
    return { msg, processed, boundary: processed ? body(m.mes).length : 0 };
}

// Run the same two awaited hooks as Tavern's streaming finalizer. MVU and
// Prompt Template own variable updates on new replies. An already processed
// partial can only use the targeted repair path below.
async function applyReply(c, row, result, check) {
    check();
    if (entries().find(r => r.ticket === row.ticket)?.applied) return toastr.info('这条回复已经找回过了。');
    const planned = await plan(c, row, result);
    check();
    if (!planned) {
        forget(row.ticket);
        return toastr.info('这条回复已经在聊天里。');
    }
    const { msg, processed, boundary } = planned;
    const index = row.index, old = c.chat[index], swipe = msg.swipe_id;
    // MVU beta throttles incoming messages for three seconds. This also
    // covers an error notification for an empty "..." placeholder.
    const wait = lastReceive + 3050 - Date.now();
    if (wait > 0 && !processed) {
        button.textContent = '等待上一条消息处理完成…';
        await new Promise(resolve => setTimeout(resolve, wait));
        check();
    }
    let repaired = false;
    if (processed && !row.received && /<\/\s*json_?patch\s*>/i.test(msg.mes)) {
        // Work on the candidate only, before rendering and saving. The active
        // chat and ticket must still match after asynchronous schema checks.
        try {
            const { repairVariables } = await import('./mvu.js');
            check();
            repaired = await repairVariables(c.chat, index, msg, boundary, eventSource);
        } catch (err) {
            if (err instanceof RecoveryError) throw err;
            // A missing schema, unsupported command or unavailable MVU must
            // never prevent recovery of the text or replay other scripts.
        }
        check();
    }
    const rows = entries(), current = rows.find(r => r.ticket === row.ticket);
    if (!current || current.applied) blocked('缓存已处理或已失效。');
    // A closing page can emit an error callback without saving any reply.
    // Its notification alone cannot suppress updates on a missing message.
    const skipEvents = processed || current.received;
    const roomAtStart = room(c);
    const stillHere = () => {
        const live = context();
        return room(live) === roomAtStart && live.chat[index] === msg && msg.swipe_id === swipe;
    };
    c.chat[index] = msg;
    try {
        if (old) c.addOneMessage(msg, { type: 'swipe', forceId: index });
        else c.addOneMessage(msg);
        // Claim before the first plugin callback: listeners may rewrite text,
        // save, change chat, or throw after applying irreversible side effects.
        current.applied = true;
        store(rows);
        pending = undefined;
    } catch {
        if (stillHere()) {
            if (old) c.chat[index] = old;
            else c.chat.pop();
            await c.reloadCurrentChat();
        }
        blocked('无法写入聊天，请重试。');
    }
    if (!skipEvents) {
        // Some Tavern Helper versions render from inside setChatMessages.
        // Count that render instead of evaluating the same EJS a second time.
        let rendered = false;
        const onRender = id => { if (Number(id) === index && stillHere()) rendered = true; };
        eventSource.on(events.CHARACTER_MESSAGE_RENDERED, onRender);
        try {
            await eventSource.emit(events.MESSAGE_RECEIVED, index, row.mode);
        } finally {
            eventSource.removeListener(events.CHARACTER_MESSAGE_RENDERED, onRender);
        }
        if (!stillHere()) return;
        if (!rendered) await eventSource.emit(events.CHARACTER_MESSAGE_RENDERED, index, row.mode);
        if (!stillHere()) return;
    }
    // Keep plugin edits (e.g. MVU status placeholder or permanent EJS)
    // in the active swipe as well as in the visible chat.
    msg.swipes[swipe] = msg.mes;
    msg.swipe_info[swipe].extra = structuredClone(msg.extra || {});
    try {
        await c.saveChat();
    } catch {
        blocked('回复已补回，但保存失败。请在酒馆保存聊天，勿重复执行变量。');
    }
    if (!stillHere()) return;
    c.swipe?.refresh?.();
    c.scrollChatToBottom();
    if (result.clipped || result.status !== 'ok') toastr.warning('只找回了部分内容，请核对末尾变量是否完整。');
    else if (repaired) toastr.success('已补回正文，并从上一楼重新计算本条 MVU 变量。');
    else if (skipEvents) toastr.warning('已补回正文，保留了已有变量。请核对末尾更新是否完整。');
    else toastr.success('已找回回复并补入当前聊天。');
}

async function recover() {
    if (busy) return;
    if (live && isGenerating()) return live.resume();
    busy = true;
    button.disabled = true;
    button.textContent = '正在找回…';
    try {
        const c = context(), identity = room(c), generation = epoch;
        if (editing()) blocked('请先结束生成或保存正在编辑的消息。');
        const row = await currentEntry(c);
        if (!row) blocked('当前对话末尾没有匹配的缓存。');
        if (delivered(row, c.chat[row.index])) return toastr.info('这条回复已经在聊天里。');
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
        const apply = () => applyReply(c, row, result, check);
        if (navigator.locks) await navigator.locks.request(key + '.' + row.room, apply);
        else await apply();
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
eventSource.on(events.CHAT_CHANGED, () => { epoch++; pending = undefined; button.style.display = 'none'; void refresh(); });
eventSource.on(events.MESSAGE_EDITED, async index => {
    epoch++;
    const row = await currentEntry(context());
    if (row?.index === Number(index)) forget(row.ticket);
    else void refresh();
});
eventSource.on(events.GENERATION_ENDED, () => setTimeout(refresh, 0));
window.addEventListener('storage', event => { if (event.key === key) void refresh(); });
