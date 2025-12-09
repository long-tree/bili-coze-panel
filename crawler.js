#!/usr/bin/env node
/**
 * Bilibili live crawler in JS.
 * - WebSocket listener for danmu/gifts/SC
 * - SQLite persistence for users (uid, nickname, weight) and danmu
 * - Per-minute danmu summarization via Coze workflow
 * Exposed API:
 *   initCrawler({ roomId, sessdata, cozeToken?, cozeWorkflowId?, cozeAppId?, summaryIntervalMs? })
 *   onDanmuSummary(callback)
 */
require('dotenv').config()
const path = require('node:path');
const http = require('node:http');
const { inflateSync, brotliDecompressSync } = require('node:zlib');
const { EventEmitter } = require('node:events');
const sqlite3 = require('sqlite3');
const WebSocket = require('ws');
const express = require('express');

const USER_AGENT = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36';
const HEARTBEAT_INTERVAL = 30_000;
const DEFAULT_SUMMARY_INTERVAL = 60_000;
const DB_FILE = path.join(__dirname, 'bilibili.sqlite');
const SUMMARY_EVENT = 'danmuSummary';
const DEFAULT_DASHBOARD_PORT = 3000;

function normalizeName(raw) {
  if (!raw) return '匿名';
  const placeholder = raw.match(/<%([^%>]+)%>/);
  const base = placeholder ? placeholder[1] : raw;
  const cleaned = base.replace(/<%|%>/g, '').replace(/<[^>]+>/g, '').trim();
  return cleaned || '匿名';
}

// --------------------- Binary protocol helpers ---------------------
function packMsg(op, body) {
  const payload = typeof body === 'string' ? Buffer.from(body) : Buffer.from(body || '');
  const packetLen = 16 + payload.length;
  const header = Buffer.alloc(16);
  header.writeUInt32BE(packetLen, 0);
  header.writeUInt16BE(16, 4);
  header.writeUInt16BE(1, 6);
  header.writeUInt32BE(op, 8);
  header.writeUInt32BE(1, 12);
  return Buffer.concat([header, payload]);
}

function parsePacket(buffer) {
  const messages = [];
  let offset = 0;
  while (offset + 16 <= buffer.length) {
    const packetLen = buffer.readUInt32BE(offset);
    const headerLen = buffer.readUInt16BE(offset + 4);
    const ver = buffer.readUInt16BE(offset + 6);
    const op = buffer.readUInt32BE(offset + 8);
    if (packetLen <= 0 || offset + packetLen > buffer.length) break;
    const body = buffer.subarray(offset + headerLen, offset + packetLen);

    if (op === 5) {
      if (ver === 0 || ver === 1) {
        try {
          messages.push(JSON.parse(body.toString('utf8')));
        } catch {
          /* ignore bad packet */
        }
      } else if (ver === 2) {
        try {
          const decompressed = inflateSync(body);
          messages.push(...parsePacket(decompressed));
        } catch {
          /* ignore bad compressed packet */
        }
      } else if (ver === 3) {
        try {
          const decompressed = brotliDecompressSync(body);
          messages.push(...parsePacket(decompressed));
        } catch {
          /* ignore */
        }
      }
    }
    offset += packetLen;
  }
  return messages;
}

// ------------------------- HTTP helpers ---------------------------
async function fetchJson(url, { headers = {}, params = {}, timeout = 7000 } = {}) {
  const u = new URL(url);
  Object.entries(params).forEach(([k, v]) => {
    if (v !== undefined && v !== null) u.searchParams.set(k, v);
  });
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeout);
  try {
    const res = await fetch(u, { headers, signal: controller.signal });
    if (!res.ok) {
      const text = await res.text();
      throw new Error(`HTTP ${res.status} ${res.statusText}: ${text}`);
    }
    return await res.json();
  } finally {
    clearTimeout(timer);
  }
}

// ------------------------- Persistence ----------------------------
class Persistence {
  static async create(dbFile) {
    const db = new sqlite3.Database(dbFile);
    const instance = new Persistence(db);
    await instance.init();
    return instance;
  }

  constructor(db) {
    this.db = db;
  }

  run(sql, params = []) {
    return new Promise((resolve, reject) => {
      this.db.run(sql, params, function cb(err) {
        if (err) return reject(err);
        resolve(this);
      });
    });
  }

  get(sql, params = []) {
    return new Promise((resolve, reject) => {
      this.db.get(sql, params, (err, row) => {
        if (err) return reject(err);
        resolve(row);
      });
    });
  }

  all(sql, params = []) {
    return new Promise((resolve, reject) => {
      this.db.all(sql, params, (err, rows) => {
        if (err) return reject(err);
        resolve(rows);
      });
    });
  }

  async init() {
    await this.run('PRAGMA journal_mode = WAL;');
    await this.run(`
      CREATE TABLE IF NOT EXISTS users (
        uid INTEGER PRIMARY KEY,
        nickname TEXT,
        weight INTEGER DEFAULT 0,
        last_entry_date TEXT,
        updated_at INTEGER
      );
    `);
    await this.run(`
      CREATE TABLE IF NOT EXISTS danmu (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        room_id INTEGER,
        uid INTEGER,
        nickname TEXT,
        content TEXT,
        ts INTEGER
      );
    `);
    await this.run('CREATE INDEX IF NOT EXISTS idx_danmu_room ON danmu(room_id);');
  }

  async getUser(uid) {
    return this.get(
      `SELECT uid, nickname, weight, last_entry_date AS lastEntryDate FROM users WHERE uid = ?`,
      [uid]
    );
  }

  async updateWeight(uid, nickname, delta, lastEntryDate = null) {
    const updatedAt = Date.now();
    await this.run(
      `
      INSERT INTO users(uid, nickname, weight, last_entry_date, updated_at)
      VALUES ($uid, $nickname, $delta, $last_entry_date, $updated_at)
      ON CONFLICT(uid) DO UPDATE SET
        nickname = excluded.nickname,
        weight = COALESCE(users.weight, 0) + excluded.weight,
        last_entry_date = COALESCE(excluded.last_entry_date, users.last_entry_date),
        updated_at = excluded.updated_at
    `,
      { $uid: uid, $nickname: nickname, $delta: delta, $last_entry_date: lastEntryDate, $updated_at: updatedAt }
    );
    return this.getUser(uid);
  }

  async recordDanmu(roomId, uid, nickname, content) {
    await this.run(
      `INSERT INTO danmu(room_id, uid, nickname, content, ts) VALUES (?, ?, ?, ?, ?)`,
      [roomId, uid, nickname, content, Date.now()]
    );
  }

  async getDanmu(roomId) {
    return this.all(`SELECT uid, nickname, content, ts FROM danmu WHERE room_id = ? ORDER BY ts ASC`, [roomId]);
  }

  async clearDanmu(roomId) {
    await this.run(`DELETE FROM danmu WHERE room_id = ?`, [roomId]);
  }

  async listUsers() {
    return this.all(
      `SELECT uid, nickname, weight, last_entry_date AS lastEntryDate FROM users ORDER BY weight DESC, uid ASC`
    );
  }

  async clearUsers() {
    await this.run(`DELETE FROM users`);
  }

  async listDanmuWithWeight(roomId) {
    const rows = await this.getDanmu(roomId);
    const result = [];
    for (const row of rows) {
      const user = await this.getUser(row.uid);
      result.push({
        ...row,
        weight: user?.weight || 0
      });
    }
    return result;
  }
}

// --------------------------- Core -------------------------------
class BilibiliCrawler extends EventEmitter {
  constructor({ roomId, sessdata, cozeToken, cozeWorkflowId, cozeAppId, summaryIntervalMs }) {
    super();
    this.shortRoomId = Number(roomId);
    this.roomId = Number(roomId);
    this.sessdata = sessdata || '';
    this.cozeToken = cozeToken || process.env.COZE_API_TOKEN || '';
    this.cozeWorkflowId = cozeWorkflowId || process.env.COZE_WORKFLOW_ID || '';
    this.cozeAppId = cozeAppId || process.env.COZE_APP_ID || '';
    this.summaryIntervalMs = summaryIntervalMs || DEFAULT_SUMMARY_INTERVAL;
    this.dbPromise = Persistence.create(DB_FILE);
    this.db = null;
    this.nameCache = new Map();
    this.ws = null;
    this.heartbeatTimer = null;
    this.summaryTimer = null;
    this.token = '';
    this.wssUrl = '';
    this.myUid = 0;
  }

  async ensureDailyEntry(uid, nickname) {
    if (!uid) return { added: false, user: null };
    const today = new Date().toISOString().slice(0, 10);
    const user = await this.db.getUser(uid);
    if (!user || user.lastEntryDate !== today) {
      const updated = await this.db.updateWeight(uid, nickname, 1, today);
      this.emit('userUpdate', { roomId: this.roomId, user: updated });
      this.emit('entry', { roomId: this.roomId, uid, nickname, ts: Date.now(), weight: updated.weight, dailyFirst: true });
      return { added: true, user: updated };
    }
    return { added: false, user };
  }

  async start() {
    this.db = await this.dbPromise;
    this.myUid = await this.fetchMyUid();
    const { realRoomId, token, wssUrl } = await this.fetchRoomInfo(this.shortRoomId);
    this.roomId = realRoomId;
    this.token = token;
    this.wssUrl = wssUrl;
    await this.connect();
    this.startSummaryLoop();
    console.log(`✅ Crawler started for room ${this.roomId}.`);
  }

  async fetchMyUid() {
    if (!this.sessdata) return 0;
    try {
      const data = await fetchJson('https://api.bilibili.com/x/web-interface/nav', {
        headers: { 'User-Agent': USER_AGENT, Cookie: `SESSDATA=${this.sessdata}` }
      });
      if (data.code === 0 && data.data?.isLogin) {
        console.log(`🔐 Logged in as ${data.data.uname} (UID ${data.data.mid})`);
        return data.data.mid;
      }
    } catch (err) {
      console.warn(`⚠️ Cookie validation failed, using guest mode: ${err.message}`);
    }
    return 0;
  }

  async fetchRoomInfo(shortId) {
    const headers = {
      'User-Agent': USER_AGENT,
      Referer: `https://live.bilibili.com/${shortId}`
    };
    if (this.sessdata) headers.Cookie = `SESSDATA=${this.sessdata}`;

    const roomInfo = await fetchJson('https://api.live.bilibili.com/room/v1/Room/get_info', {
      headers,
      params: { id: shortId }
    });
    if (roomInfo.code !== 0) throw new Error(`房间查询失败: ${roomInfo.message || '未知错误'}`);
    const realRoomId = roomInfo.data.room_id;
    const ownerName = roomInfo.data?.anchor_info?.base_info?.uname || '未知主播';
    console.log(`🎯 Target room ${ownerName} (${realRoomId})`);

    const conf = await fetchJson('https://api.live.bilibili.com/room/v1/Danmu/getConf', {
      headers,
      params: { room_id: realRoomId, platform: 'pc', player: 'web' }
    });
    if (conf.code !== 0) throw new Error(`获取弹幕配置失败: ${conf.message}`);
    const server = conf.data.host_server_list?.[0];
    if (!server) throw new Error('未获取到弹幕服务器列表');
    return {
      realRoomId,
      token: conf.data.token,
      wssUrl: `wss://${server.host}:${server.wss_port}/sub`
    };
  }

  async connect() {
    if (!this.wssUrl || !this.token) throw new Error('缺少 WSS 配置');
    if (this.ws) {
      this.ws.removeAllListeners();
      this.ws.terminate?.();
    }

    const headers = { 'User-Agent': USER_AGENT };
    this.ws = new WebSocket(this.wssUrl, { headers });

    this.ws.on('open', () => this.handleOpen());
    this.ws.on('message', (data) => this.handleMessage(data));
    this.ws.on('error', (err) => console.error('WS 错误', err));
    this.ws.on('close', (code) => {
      console.warn(`WS 连接断开: ${code}, retrying in 5s...`);
      this.stopHeartbeat();
      setTimeout(() => this.connect().catch((e) => console.error('重连失败', e)), 5000);
    });
  }

  handleOpen() {
    const auth = {
      uid: this.myUid,
      roomid: this.roomId,
      protover: 2,
      platform: 'web',
      type: 2,
      key: this.token
    };
    this.ws.send(packMsg(7, JSON.stringify(auth)));
    console.log('🔌 已连接，鉴权包已发送');
    this.startHeartbeat();
  }

  handleMessage(raw) {
    const packets = parsePacket(Buffer.from(raw));
    for (const pkt of packets) {
      if (pkt && typeof pkt === 'object') {
        this.dispatchCommand(pkt).catch((err) => {
          console.error('处理消息失败', err);
        });
      }
    }
  }

  startHeartbeat() {
    this.stopHeartbeat();
    this.heartbeatTimer = setInterval(() => {
      try {
        this.ws?.send(packMsg(2, ''));
      } catch {
        /* ignore */
      }
    }, HEARTBEAT_INTERVAL);
  }

  stopHeartbeat() {
    if (this.heartbeatTimer) clearInterval(this.heartbeatTimer);
    this.heartbeatTimer = null;
  }

  async dispatchCommand(data) {
    const cmd = data.cmd || '';
    if (cmd.includes('DANMU_MSG')) return this.handleDanmu(data);
    if (cmd === 'SEND_GIFT') return this.handleGift(data);
    if (cmd === 'SUPER_CHAT_MESSAGE' || cmd === 'SUPER_CHAT_MESSAGE_JPN') return this.handleSuperChat(data);
    if (cmd === 'GUARD_BUY') return this.handleGuardBuy(data);
    if (cmd === 'INTERACT_WORD') return this.handleInteract(data);
    if (cmd === 'LIKE_INFO_V3_CLICK') return this.handleLike(data);
    if (cmd === 'ENTRY_EFFECT') return this.handleEntryEffect(data);
  }

  async resolveName(uid, currentName) {
    const sanitized = normalizeName(currentName);
    if (!uid || currentName.includes('***')) {
      if (this.nameCache.has(uid)) return this.nameCache.get(uid);
      try {
        const headers = { 'User-Agent': USER_AGENT };
        if (this.sessdata) headers.Cookie = `SESSDATA=${this.sessdata}`;
        const card = await fetchJson('https://api.bilibili.com/x/web-interface/card', {
          headers,
          params: { mid: uid },
          timeout: 5000
        });
        if (card.code === 0) {
          const realName = normalizeName(card.data?.card?.name || sanitized);
          this.nameCache.set(uid, realName);
          return realName;
        }
      } catch {
        /* ignore */
      }
    }
    this.nameCache.set(uid, sanitized);
    return sanitized;
  }

  async handleDanmu(data) {
    const info = data.info;
    if (!Array.isArray(info) || info.length < 3) return;
    const uid = info[2]?.[0] || 0;
    const rawName = info[2]?.[1] || '匿名';
    const content = info[1] || '';
    const nickname = await this.resolveName(uid, rawName);
    await this.ensureDailyEntry(uid, nickname);
    const user = await this.db.updateWeight(uid, nickname, 1);
    const ts = Date.now();
    await this.db.recordDanmu(this.roomId, uid, nickname, content);
    console.log(`💬 [弹幕] ${nickname}: ${content} (权重 ${user.weight})`);
    this.emit('userUpdate', { roomId: this.roomId, user });
    this.emit('danmu', { roomId: this.roomId, uid, nickname, content, ts, weight: user.weight });
  }

  async handleGift(data) {
    const d = data.data || {};
    const uid = d.uid || 0;
    const nickname = await this.resolveName(uid, d.uname || '匿名');
    const totalCoin = Number(d.total_coin) || 0;
    const coinType = d.coin_type || 'gold';

    let weightDelta = 0;
    if (coinType === 'silver') {
      weightDelta = Math.floor(totalCoin / 100); // 100 银瓜子 = 1 权重
    } else {
      weightDelta = Math.floor(totalCoin / 100); // 1 电池 = 1 权重, total_coin 为电池*100
    }

    await this.ensureDailyEntry(uid, nickname);
    const user = await this.db.updateWeight(uid, nickname, weightDelta);
    const battery = weightDelta;
    if (weightDelta > 0) {
      console.log(`🎁 [礼物] ${nickname} 投喂 ${d.num || 1}x ${d.giftName} (+${battery} 权重, 总权重 ${user.weight})`);
    } else {
      console.log(`🎁 [礼物] ${nickname} 投喂 ${d.num || 1}x ${d.giftName} (免费礼物, 权重 ${user.weight})`);
    }
    this.emit('userUpdate', { roomId: this.roomId, user });
    this.emit('gift', {
      roomId: this.roomId,
      uid,
      nickname,
      giftName: d.giftName,
      num: d.num || 1,
      weightDelta,
      ts: Date.now(),
      weight: user.weight
    });
  }

  async handleSuperChat(data) {
    const d = data.data || {};
    const uid = d.uid || d.user_info?.uid || 0;
    const nickname = await this.resolveName(uid, d.user_info?.uname || '匿名');
    const price = Number(d.price || d.rmb || 0);
    // 按电池换算：约等于 price(元) * 10 电池
    const battery = Math.max(1, Math.round(price * 10));
    await this.ensureDailyEntry(uid, nickname);
    const user = await this.db.updateWeight(uid, nickname, battery);
    const message = d.message || d.message_jpn || '';
    await this.db.recordDanmu(this.roomId, uid, nickname, message);
    console.log(`💥 [SC] ${nickname} 发送SC ¥${price} (+${battery} 权重, 总权重 ${user.weight})`);
    this.emit('userUpdate', { roomId: this.roomId, user });
    this.emit('superchat', {
      roomId: this.roomId,
      uid,
      nickname,
      price,
      weightDelta: battery,
      message,
      ts: Date.now(),
      weight: user.weight
    });
  }

  async handleGuardBuy(data) {
    const d = data.data || {};
    const uid = d.uid || 0;
    const nickname = await this.resolveName(uid, d.username || '匿名');
    const price = Number(d.price || 0);
    const battery = Math.floor(price / 100); // 与 Python 脚本保持一致
    await this.ensureDailyEntry(uid, nickname);
    const user = await this.db.updateWeight(uid, nickname, battery);
    console.log(`🛡️ [大航海] ${nickname} 购买 ${d.gift_name || '大航海'} (+${battery} 权重, 总权重 ${user.weight})`);
    this.emit('userUpdate', { roomId: this.roomId, user });
    this.emit('guard', {
      roomId: this.roomId,
      uid,
      nickname,
      giftName: d.gift_name || '大航海',
      num: d.num || 1,
      price,
      weightDelta: battery,
      ts: Date.now(),
      weight: user.weight
    });
  }

  async handleInteract(data) {
    const d = data.data || {};
    const uid = d.uid || 0;
    const nickname = await this.resolveName(uid, d.uname || '匿名');
    if (d.msg_type === 1) {
      const today = new Date().toISOString().slice(0, 10);
      const user = await this.db.getUser(uid);
      if (!user || user.lastEntryDate !== today) {
        const updated = await this.db.updateWeight(uid, nickname, 1, today);
        console.log(`🚪 [进场] ${nickname} 今日首次进场 (+1 权重, 总权重 ${updated.weight})`);
        this.emit('userUpdate', { roomId: this.roomId, user: updated });
        this.emit('entry', { roomId: this.roomId, uid, nickname, ts: Date.now(), weight: updated.weight, dailyFirst: true });
      } else {
        await this.db.updateWeight(uid, nickname, 0, today);
        console.log(`🚪 [进场] ${nickname} 已记录今日进场 (权重 ${user.weight})`);
        this.emit('entry', { roomId: this.roomId, uid, nickname, ts: Date.now(), weight: user.weight, dailyFirst: false });
      }
    }
  }

  async handleLike(data) {
    const d = data.data || {};
    const uid = d.uid || 0;
    const nickname = await this.resolveName(uid, d.uname || '匿名');
    await this.ensureDailyEntry(uid, nickname);
    console.log(`👍 [点赞] ${nickname} 点赞 (+1 权重)`);
    const user = await this.db.updateWeight(uid, nickname, 1);
    this.emit('userUpdate', { roomId: this.roomId, user });
    this.emit('like', { roomId: this.roomId, uid, nickname, ts: Date.now(), weight: user?.weight });
  }

  async handleEntryEffect(data) {
    const d = data.data || {};
    const uid = d.uid || 0;
    const nickname = await this.resolveName(uid, d.copy_writing || d.uname || '匿名');
    const today = new Date().toISOString().slice(0, 10);
    const user = await this.db.getUser(uid);
    if (!user || user.lastEntryDate !== today) {
      const updated = await this.db.updateWeight(uid, nickname, 1, today);
      console.log(`🚪 [特效进场] ${nickname} (+1 权重, 总权重 ${updated.weight})`);
      this.emit('userUpdate', { roomId: this.roomId, user: updated });
      this.emit('entryEffect', { roomId: this.roomId, uid, nickname, ts: Date.now(), weight: updated.weight, dailyFirst: true });
    }
  }

  startSummaryLoop() {
    if (this.summaryTimer) clearInterval(this.summaryTimer);
    this.summaryTimer = setInterval(() => {
      this.summarizeDanmu().catch((err) => console.error('总结失败', err));
    }, this.summaryIntervalMs);
  }

  setSummaryInterval(ms) {
    if (!Number.isFinite(ms) || ms < 5_000) {
      throw new Error('summaryIntervalMs 必须 >= 5000');
    }
    this.summaryIntervalMs = ms;
    this.startSummaryLoop();
    this.emit('config', { summaryIntervalMs: this.summaryIntervalMs });
  }

  async summarizeDanmu() {
    const messages = await this.db.getDanmu(this.roomId);
    if (!messages.length) return;

    const enriched = [];
    for (let idx = 0; idx < messages.length; idx++) {
      const m = messages[idx];
      const user = (await this.db.getUser(m.uid)) || { weight: 0, nickname: m.nickname };
      enriched.push({
        index: idx + 1,
        uid: m.uid,
        nickname: user.nickname || m.nickname,
        weight: user.weight || 0,
        content: m.content
      });
    }

    await this.db.clearDanmu(this.roomId);
    this.emit('danmuCleared', { roomId: this.roomId, cleared: messages.length, at: new Date().toISOString() });
    const prompt = enriched
      .map((m) => `#${m.index} [${m.nickname}|权重${m.weight}|UID${m.uid}]: ${m.content}`)
      .join('\n');

    const cozePayload = enriched.map((m) => ({
      name: m.nickname,
      text: m.content,
      weight: m.weight
    }));

    const cozeResult = await this.callCoze(prompt, enriched, cozePayload);
    if (cozeResult) {
      const summaryPayload = {
        roomId: this.roomId,
        at: new Date().toISOString(),
        messages: enriched,
        prompt,
        cozePayload,
        cozeResult,
        cozeText: cozeResult.text || []
      };
      this.lastSummary = summaryPayload;
      this.emit(SUMMARY_EVENT, summaryPayload);
      this.emit('summary', summaryPayload);
    }
  }

  async callCoze(prompt, enrichedMessages, cozePayload) {
    if (!this.cozeToken || !this.cozeWorkflowId) {
      console.warn('⚠️ 未配置 COZE_API_TOKEN/COZE_WORKFLOW_ID，跳过总结调用');
      return null;
    }
    const url = 'https://api.coze.cn/v1/workflow/stream_run';
    const body = {
      workflow_id: this.cozeWorkflowId,
      app_id: this.cozeAppId || undefined,
      parameters: {
        text_input: prompt,
        room_id: this.roomId,
        user_count: enrichedMessages.length,
        danmu: cozePayload
      }
    };
    const res = await fetch(url, {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${this.cozeToken}`,
        'Content-Type': 'application/json'
      },
      body: JSON.stringify(body)
    });
    if (!res.ok) {
      const text = await res.text();
      console.error(`Coze 调用失败: ${res.status} ${res.statusText} ${text}`);
      return null;
    }

    // 解析 SSE 流
    const decoder = new TextDecoder();
    const reader = res.body.getReader();
    let buffer = '';
    let current = { id: '', event: '', data: '' };
    const packages = [];
    const textOutputs = [];

    const pushPacket = () => {
      if (!current.data) return;
      const pkt = { id: current.id, event: current.event, data: current.data };
      packages.push(pkt);
      try {
        const obj = JSON.parse(current.data);
        // 只保留 Message 类型的 text 内容，过滤 End 等节点（如 {"ret":"0"}）
        if (obj.node_type === 'Message' && obj.content_type === 'text' && obj.content) {
          textOutputs.push(obj.content);
        }
      } catch {
        // ignore parse error, still keep raw packet
      }
      current = { id: '', event: '', data: '' };
    };

    while (true) {
      const { done, value } = await reader.read();
      buffer += decoder.decode(value || new Uint8Array(), { stream: !done });
      let index;
      while ((index = buffer.indexOf('\n')) >= 0) {
        const line = buffer.slice(0, index).replace(/\r$/, '');
        buffer = buffer.slice(index + 1);
        if (line.trim() === '') {
          pushPacket();
          continue;
        }
        if (line.startsWith('id:')) current.id = line.slice(3).trim();
        else if (line.startsWith('event:')) current.event = line.slice(6).trim();
        else if (line.startsWith('data:')) current.data = line.slice(5).trim();
      }
      if (done) break;
    }
    pushPacket();

    if (!packages.length) return null;
    return { packages, text: textOutputs };
  }
}

// ------------------------- Public API ----------------------------
const summaryEmitter = new EventEmitter();
let currentCrawler = null;

function wireSummary(crawler) {
  crawler.on(SUMMARY_EVENT, (payload) => summaryEmitter.emit(SUMMARY_EVENT, payload));
}

async function initCrawler(options) {
  currentCrawler = new BilibiliCrawler(options);
  wireSummary(currentCrawler);
  await currentCrawler.start();
  return currentCrawler;
}

function onDanmuSummary(handler) {
  summaryEmitter.on(SUMMARY_EVENT, handler);
}

async function startDashboardServer({ port = DEFAULT_DASHBOARD_PORT } = {}) {
  if (!currentCrawler) {
    throw new Error('请先调用 initCrawler 再开启 dashboard');
  }
  const app = express();
  app.use(express.json());

  app.get('/api/users', async (_req, res) => {
    try {
      const users = await currentCrawler.db.listUsers();
      res.json({ users });
    } catch (err) {
      res.status(500).json({ error: err.message });
    }
  });

  app.post('/api/reset-users', async (_req, res) => {
    try {
      await currentCrawler.db.clearUsers();
      const users = await currentCrawler.db.listUsers();
      res.json({ ok: true, users });
    } catch (err) {
      res.status(500).json({ error: err.message });
    }
  });

  app.get('/api/danmu', async (_req, res) => {
    try {
      const danmu = await currentCrawler.db.listDanmuWithWeight(currentCrawler.roomId);
      res.json({ danmu });
    } catch (err) {
      res.status(500).json({ error: err.message });
    }
  });

  app.get('/api/config', (_req, res) => {
    res.json({ summaryIntervalMs: currentCrawler.summaryIntervalMs });
  });

  app.post('/api/config', (req, res) => {
    try {
      const ms = Number(req.body.summaryIntervalMs);
      currentCrawler.setSummaryInterval(ms);
      res.json({ ok: true, summaryIntervalMs: currentCrawler.summaryIntervalMs });
    } catch (err) {
      res.status(400).json({ error: err.message });
    }
  });

  app.get('/', (_req, res) => {
    res.setHeader('Content-Type', 'text/html; charset=utf-8');
    res.send(DASHBOARD_HTML);
  });

  const server = http.createServer(app);
  const wss = new WebSocket.Server({ server, path: '/ws' });

  const broadcast = (obj) => {
    const data = JSON.stringify(obj);
    wss.clients.forEach((c) => {
      if (c.readyState === WebSocket.OPEN) c.send(data);
    });
  };

  wss.on('connection', async (ws) => {
    ws.send(JSON.stringify({ type: 'hello', roomId: currentCrawler.roomId }));
    const users = await currentCrawler.db.listUsers();
    const danmu = await currentCrawler.db.listDanmuWithWeight(currentCrawler.roomId);
    ws.send(JSON.stringify({
      type: 'snapshot',
      users,
      danmu,
      config: { summaryIntervalMs: currentCrawler.summaryIntervalMs },
      lastSummary: currentCrawler.lastSummary || null
    }));
  });

  const forward = (type) => (payload) => broadcast({ type, payload });
  currentCrawler.on('userUpdate', forward('userUpdate'));
  currentCrawler.on('danmu', forward('danmu'));
  currentCrawler.on('gift', forward('gift'));
  currentCrawler.on('superchat', forward('superchat'));
  currentCrawler.on('guard', forward('guard'));
  currentCrawler.on('entry', forward('entry'));
  currentCrawler.on('entryEffect', forward('entryEffect'));
  currentCrawler.on('like', forward('like'));
  currentCrawler.on('config', forward('config'));
  currentCrawler.on('summary', forward('summary'));
  currentCrawler.on('danmuCleared', forward('danmuCleared'));
  currentCrawler.on(SUMMARY_EVENT, forward('danmuSummary'));

  await new Promise((resolve) => server.listen(port, resolve));
  console.log(`📊 Dashboard running at http://localhost:${port}/`);
  return { app, server, wss, port };
}

const DASHBOARD_HTML = `
<!DOCTYPE html>
<html lang="zh">
<head>
  <meta charset="UTF-8" />
  <title>Bilibili Crawler Dashboard</title>
  <style>
    body { font-family: "Segoe UI", sans-serif; background: #0b1622; color: #e8f1f8; margin: 0; padding: 0; }
    header { padding: 16px; background: linear-gradient(90deg,#0f2027,#203a43,#2c5364); }
    h1 { margin: 0; font-size: 20px; }
    main { display: grid; grid-template-columns: 1.2fr 0.8fr; gap: 16px; padding: 16px; }
    section { background: #111d2b; border: 1px solid #1e2c3a; border-radius: 8px; padding: 12px; box-shadow: 0 6px 16px rgba(0,0,0,0.35); }
    h2 { margin: 0 0 8px; font-size: 16px; color: #9cd0ff; }
    table { width: 100%; border-collapse: collapse; font-size: 13px; }
    th, td { padding: 6px 8px; text-align: left; border-bottom: 1px solid #1e2c3a; }
    th { color: #9cd0ff; }
    .log { height: 220px; overflow-y: auto; background: #0c141d; border: 1px solid #1e2c3a; border-radius: 6px; padding: 8px; font-size: 13px; }
    .pill { display: inline-block; padding: 2px 8px; border-radius: 999px; background: #203a43; color: #9cd0ff; font-size: 11px; }
    .controls { display: flex; gap: 8px; flex-wrap: wrap; align-items: center; margin-top: 8px; }
    .controls input { background: #0c141d; border: 1px solid #1e2c3a; border-radius: 4px; padding: 6px 8px; color: #e8f1f8; width: 120px; }
    .controls button { background: #1f6feb; border: none; color: white; padding: 6px 10px; border-radius: 4px; cursor: pointer; }
    .controls button.secondary { background: #334155; }
    .two-col { display: grid; grid-template-columns: 1fr; gap: 12px; }
  </style>
</head>
<body>
  <header>
    <h1>直播实时看板</h1>
    <div id="status" style="margin-top:6px;color:#9cd0ff;">连接中...</div>
  </header>
  <main class="two-col">
    <section>
      <h2>参数设置</h2>
      <div class="controls">
        <label>总结间隔(ms):
          <input id="summary-interval" type="number" min="5000" step="5000" value="60000" />
        </label>
        <button id="save-config">保存</button>
        <button id="reset-users" class="secondary">清空用户权重</button>
      </div>
    </section>
    <section>
      <h2>用户权重</h2>
      <table id="users-table">
        <thead><tr><th>#</th><th>昵称</th><th>UID</th><th>权重</th><th>最后进场</th></tr></thead>
        <tbody></tbody>
      </table>
    </section>
    <section>
      <h2>实时事件</h2>
      <div id="log" class="log"></div>
    </section>
    <section>
      <h2>当前弹幕</h2>
      <div id="danmu-list" class="log"></div>
    </section>
    <section>
      <h2>发送给 Coze 的弹幕 JSON</h2>
      <pre id="coze-payload" class="log" style="white-space: pre-wrap;"></pre>
    </section>
    <section>
      <h2>上一轮总结结果</h2>
      <pre id="summary-result" class="log" style="white-space: pre-wrap;"></pre>
    </section>
    <section>
      <h2>Coze 返回包</h2>
      <pre id="coze-packages" class="log" style="white-space: pre-wrap;"></pre>
    </section>
    <section>
      <h2>Coze 文本输出</h2>
      <pre id="coze-text" class="log" style="white-space: pre-wrap;"></pre>
    </section>
  </main>
  <script>
    const ws = new WebSocket((location.protocol === 'https:' ? 'wss://' : 'ws://') + location.host + '/ws');
    const statusEl = document.getElementById('status');
    const tbody = document.querySelector('#users-table tbody');
    const logEl = document.getElementById('log');
    const danmuEl = document.getElementById('danmu-list');
    const cozeEl = document.getElementById('coze-payload');
    const summaryEl = document.getElementById('summary-result');
    const packagesEl = document.getElementById('coze-packages');
    const cozeTextEl = document.getElementById('coze-text');
    const intervalInput = document.getElementById('summary-interval');
    const saveBtn = document.getElementById('save-config');
    const resetBtn = document.getElementById('reset-users');
    let users = [];
    let danmuList = [];

    ws.onopen = () => statusEl.textContent = '已连接';
    ws.onclose = () => statusEl.textContent = '连接已断开';
    ws.onerror = () => statusEl.textContent = '连接错误';

    ws.onmessage = (event) => {
      try {
        const msg = JSON.parse(event.data);
        handleMsg(msg);
      } catch (e) {
        console.error(e);
      }
    };

    function handleMsg(msg) {
      const { type, payload } = msg;
      if (type === 'snapshot') {
        users = msg.users || [];
        danmuList = msg.danmu || [];
        if (msg.config?.summaryIntervalMs) intervalInput.value = msg.config.summaryIntervalMs;
        renderUsers();
        renderDanmu();
        if (msg.lastSummary) {
          summaryEl.textContent = JSON.stringify(msg.lastSummary, null, 2);
          if (msg.lastSummary.cozeResult?.packages) {
            packagesEl.textContent = JSON.stringify(msg.lastSummary.cozeResult.packages, null, 2);
          }
          if (msg.lastSummary.cozeText) {
            cozeTextEl.textContent = (msg.lastSummary.cozeText || []).join('\\n');
          }
        }
        return;
      }
      if (type === 'userUpdate') {
        const u = payload.user;
        if (!u) return;
        const idx = users.findIndex((x) => x.uid === u.uid);
        if (idx >= 0) users[idx] = { ...users[idx], ...u };
        else users.push(u);
        renderUsers();
      }
      if (type === 'danmu') {
        danmuList.push(payload);
        if (danmuList.length > 200) danmuList.shift();
        renderDanmu();
      }
      if (type === 'config' && payload?.summaryIntervalMs) {
        intervalInput.value = payload.summaryIntervalMs;
      }
      if (type === 'danmuCleared') {
        danmuList = [];
        renderDanmu();
      }
      if (type === 'summary') {
        if (payload?.cozePayload) {
          cozeEl.textContent = JSON.stringify(payload.cozePayload, null, 2);
        }
        if (payload?.cozeResult) {
          summaryEl.textContent = JSON.stringify(payload.cozeResult, null, 2);
        }
        if (payload?.cozeResult?.packages) {
          packagesEl.textContent = JSON.stringify(payload.cozeResult.packages, null, 2);
        }
        if (payload?.cozeText) {
          cozeTextEl.textContent = (payload.cozeText || []).join('\\n');
        }
        danmuList = [];
        renderDanmu();
      }
      appendLog(type, payload);
    }

    function renderUsers() {
      users.sort((a, b) => (b.weight || 0) - (a.weight || 0));
      tbody.innerHTML = users.map((u, i) => 
        \`<tr><td>\${i + 1}</td><td>\${escapeHtml(u.nickname || '')}</td><td>\${u.uid}</td><td>\${u.weight || 0}</td><td>\${u.lastEntryDate || '-'}</td></tr>\`
      ).join('');
    }

    function renderDanmu() {
      danmuEl.innerHTML = danmuList.map((d, idx) => {
        const time = new Date(d.ts || Date.now()).toLocaleTimeString();
        return \`<div><span class="pill">\${idx + 1}</span> <span class="pill">\${time}</span> UID:\${d.uid} | 权重:\${d.weight || 0} | [\${escapeHtml(d.nickname)}] \${escapeHtml(d.content || '')}</div>\`;
      }).join('');
      danmuEl.scrollTop = danmuEl.scrollHeight;
    }

    function appendLog(type, payload) {
      const time = new Date().toLocaleTimeString();
      let text = '';
      switch (type) {
        case 'danmu':
          text = \`[弹幕] \${payload.nickname}: \${payload.content}\`;
          break;
        case 'gift':
          text = \`[礼物] \${payload.nickname} -> \${payload.giftName} x\${payload.num} (+\${payload.weightDelta})\`;
          break;
        case 'superchat':
          text = \`[SC] \${payload.nickname} ¥\${payload.price} (+\${payload.weightDelta}) \${payload.message || ''}\`;
          break;
        case 'guard':
          text = \`[大航海] \${payload.nickname} \${payload.giftName} x\${payload.num} (+\${payload.weightDelta})\`;
          break;
        case 'entry':
          text = \`[进场] \${payload.nickname} \${payload.dailyFirst ? '首次今日+1' : ''}\`;
          break;
        case 'entryEffect':
          text = \`[进场特效] \${payload.nickname} (+1)\`;
          break;
        case 'like':
          text = \`[点赞] \${payload.nickname} (+1)\`;
          break;
        case 'danmuSummary':
        case 'summary':
          text = \`[总结] \${payload?.cozeResult ? '已返回结果' : '无结果'}\`;
          break;
        default:
          text = \`[\${type}] \${JSON.stringify(payload)}\`;
      }
      const line = document.createElement('div');
      line.innerHTML = \`<span class="pill">\${time}</span> \${escapeHtml(text)}\`;
      logEl.appendChild(line);
      logEl.scrollTop = logEl.scrollHeight;
    }

    function escapeHtml(str) {
      return String(str || '')
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;')
        .replace(/'/g, '&#39;');
    }

    saveBtn.onclick = async () => {
      const ms = Number(intervalInput.value);
      try {
        const res = await fetch('/api/config', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ summaryIntervalMs: ms })
        });
        const data = await res.json();
        if (!res.ok) throw new Error(data.error || '配置保存失败');
        statusEl.textContent = '配置已保存，间隔: ' + data.summaryIntervalMs + 'ms';
      } catch (e) {
        alert(e.message);
      }
    };

    resetBtn.onclick = async () => {
      if (!confirm('确定清空用户权重数据？')) return;
      try {
        const res = await fetch('/api/reset-users', { method: 'POST' });
        const data = await res.json();
        if (!res.ok) throw new Error(data.error || '重置失败');
        users = data.users || [];
        renderUsers();
        statusEl.textContent = '用户权重已清空';
      } catch (e) {
        alert(e.message);
      }
    };

    // 初始拉取配置和弹幕（避免等待WS事件）
    fetch('/api/config').then(r => r.json()).then(cfg => {
      if (cfg.summaryIntervalMs) intervalInput.value = cfg.summaryIntervalMs;
    }).catch(() => {});
    fetch('/api/danmu').then(r => r.json()).then(d => {
      danmuList = d.danmu || [];
      renderDanmu();
    }).catch(() => {});
  </script>
</body>
</html>
`;

module.exports = {
  initCrawler,
  onDanmuSummary,
  startDashboardServer
};

// Optional CLI usage for quick testing via env vars
if (require.main === module) {
  const roomId = process.env.BILI_ROOM_ID;
  const sessdata = process.env.SESSDATA || process.env.BILI_SESSDATA || '';
  if (!roomId) {
    console.error('请设置环境变量 BILI_ROOM_ID 和可选的 SESSDATA 后运行。');
    process.exit(1);
  }
  const dashboardEnabled = process.env.DASHBOARD_ENABLED !== '0';
  const dashboardPort = Number(process.env.DASHBOARD_PORT || DEFAULT_DASHBOARD_PORT);

  onDanmuSummary((payload) => {
    console.log('📦 总结事件', JSON.stringify(payload, null, 2));
  });

  initCrawler({
    roomId,
    sessdata,
    cozeToken: process.env.COZE_API_TOKEN,
    cozeWorkflowId: process.env.COZE_WORKFLOW_ID,
    cozeAppId: process.env.COZE_APP_ID
  })
    .then(() => {
      if (dashboardEnabled) {
        startDashboardServer({ port: dashboardPort }).catch((err) => console.error('Dashboard 启动失败', err));
      }
    })
    .catch((err) => {
      console.error('启动失败', err);
      process.exit(1);
    });
}
