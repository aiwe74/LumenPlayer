/* LUMEN DLNA 网桥 — 零依赖，需要 Node.js 18+
 *
 * 启动: node dlna-bridge.mjs        （可选环境变量 LUMEN_DLNA_PORT 改端口，默认 46300）
 * 作用:
 *   1. SSDP 组播发现局域网内的 DLNA 渲染器（MediaRenderer）与媒体服务器（MediaServer/NAS）;
 *   2. 接收播放器上传的音频字节，落盘后以支持 Range 的 HTTP 媒体流提供给渲染器;
 *   3. 通过 SOAP 控制渲染器播放/暂停/停止/跳转/音量;
 *   4. 浏览 NAS 的 ContentDirectory（文件夹/曲目），并以代理流方式供浏览器播放。
 *
 * 纯浏览器无法做 UDP 组播发现与对外媒体服务，因此需要本网桥作为本地桥接。
 */
import { createServer } from 'node:http';
import { spawn } from 'node:child_process';
import { createReadStream, createWriteStream } from 'node:fs';
import { writeFile, mkdir, unlink, stat } from 'node:fs/promises';
import { tmpdir, networkInterfaces } from 'node:os';
import { join, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import dgram from 'node:dgram';
import { Readable } from 'node:stream';
import { URL } from 'node:url';

const PORT = Number(process.env.LUMEN_DLNA_PORT || 46300);
const MEDIA_DIR = join(tmpdir(), 'lumen-dlna');
const APP_DIR = dirname(fileURLToPath(import.meta.url));
try { process.title = 'LUMEN DLNA'; } catch (e) {} /* 控制台窗口标题（manage.cmd 的窗口标题兜底能匹配） */

/* 日志时间戳（用户要求）：所有 console.log/console.error 输出统一加 YYYYMMDD-HH:MM:SS 前缀 */
{
  const _log = console.log, _err = console.error;
  const ts = () => {
    const d = new Date(), p = n => String(n).padStart(2, '0');
    return d.getFullYear() + p(d.getMonth() + 1) + p(d.getDate()) + '-' +
           p(d.getHours()) + ':' + p(d.getMinutes()) + ':' + p(d.getSeconds());
  };
  console.log = (...a) => _log('[' + ts() + ']', ...a);
  console.error = (...a) => _err('[' + ts() + ']', ...a);
}

const devices = new Map();   // descUrl -> {id,name,descUrl,avUrl,cmUrl,rcUrl,lastSeen}
const servers = new Map();   // descUrl -> {id,name,descUrl,cdUrl,lastSeen}
const media = new Map();     // mediaId -> {path,size,type,name}
let mediaSeq = 0;
const covers = new Map();    // coverId -> Buffer（封面小图，内存托管）
let coverSeq = 0;

function lanIp() {
  for (const list of Object.values(networkInterfaces())) {
    for (const ni of list || []) {
      if (ni.family === 'IPv4' && !ni.internal) return ni.address;
    }
  }
  return '127.0.0.1';
}
const LAN_IP = lanIp();
const BASE = `http://${LAN_IP}:${PORT}`;

/* ---------------- SSDP 发现 ---------------- */
function discover() {
  const sock = dgram.createSocket('udp4');
  sock.on('error', () => {});
  const mks = (st) => Buffer.from(
    'M-SEARCH * HTTP/1.1\r\n' +
    'HOST: 239.255.255.250:1900\r\n' +
    'MAN: "ssdp:discover"\r\n' +
    'MX: 2\r\n' +
    'ST: ' + st + '\r\n\r\n'
  );
  const msgs = [
    mks('urn:schemas-upnp-org:device:MediaRenderer:1'),
    mks('urn:schemas-upnp-org:device:MediaServer:1'),
    mks('ssdp:all'),
  ];
  const send = () => { for (const msg of msgs) { try { sock.send(msg, 0, msg.length, 1900, '239.255.255.250'); } catch (e) {} } };
  sock.on('message', (buf, rinfo) => {
    const txt = buf.toString('utf8');
    const loc = /^LOCATION\s*:\s*(\S+)/im.exec(txt);
    if (!loc) return;
    if (/MediaRenderer/i.test(txt)) addDevice(loc[1]);
    if (/MediaServer/i.test(txt)) addServer(loc[1]);
  });
  sock.bind(() => {
    sock.setBroadcast(true);
    send();
    const t = setInterval(send, 1200);
    setTimeout(() => { clearInterval(t); try { sock.close(); } catch (e) {} }, 6000);
  });
}

/* 从设备描述 XML 中找指定服务的 controlURL（相对地址按描述 URL 解析） */
function findCtl(xml, base, svc) {
  const re = /<service>([\s\S]*?)<\/service>/g;
  let m;
  while ((m = re.exec(xml))) {
    const b = m[1];
    const t = /<serviceType>([^<]*)<\/serviceType>/.exec(b);
    const c = /<controlURL>([^<]*)<\/controlURL>/.exec(b);
    if (t && c && t[1].includes(svc)) return new URL(c[1], base).href;
  }
  return null;
}

async function addServer(descUrl) {
  if (servers.has(descUrl)) { servers.get(descUrl).lastSeen = Date.now(); return; }
  try {
    const res = await fetch(descUrl, { signal: AbortSignal.timeout(5000) });
    if (!res.ok) return;
    const xml = await res.text();
    const friendly = /<friendlyName>([^<]*)<\/friendlyName>/.exec(xml);
    const cdUrl = findCtl(xml, new URL(descUrl), 'ContentDirectory');
    if (!cdUrl) return;
    servers.set(descUrl, { id: descUrl, name: (friendly ? friendly[1] : '') || 'DLNA 服务器', descUrl, cdUrl, lastSeen: Date.now() });
    console.log('[DLNA] 发现服务器:', servers.get(descUrl).name, '|', descUrl);
  } catch (e) {}
}

async function addDevice(descUrl) {
  if (devices.has(descUrl)) { devices.get(descUrl).lastSeen = Date.now(); return; }
  try {
    const res = await fetch(descUrl, { signal: AbortSignal.timeout(5000) });
    if (!res.ok) return;
    const xml = await res.text();
    /* 只接受渲染器（有 AVTransport 服务） */
    if (!/<deviceType>\s*urn:schemas-upnp-org:device:MediaRenderer/i.test(xml) &&
        !/<serviceType>\s*urn:schemas-upnp-org:service:AVTransport/i.test(xml)) return;
    const friendly = /<friendlyName>([^<]*)<\/friendlyName>/.exec(xml);
    const avUrl = findCtl(xml, new URL(descUrl), 'AVTransport');
    if (!avUrl) return;
    const services = [...xml.matchAll(/<serviceType>([^<]*)<\/serviceType>/g)].map(m => m[1]);
    console.log('[DLNA] 设备', (friendly ? friendly[1] : '') || '?', '服务:', services.join(' | '));
    /* 记录渲染器支持的媒体格式（诊断投屏兼容性用） */
    const cmUrl = findCtl(xml, new URL(descUrl), 'ConnectionManager');
    try {
      const pi = await soap(cmUrl, 'ConnectionManager', 'GetProtocolInfo', {});
      const src = /<Source>([\s\S]*?)<\/Source>/.exec(pi);
      if (src) console.log('[DLNA] 设备', (friendly ? friendly[1] : '') || '?', '支持的格式:', src[1].replace(/\s+/g, ' ').slice(0, 400));
    } catch (e) {}
    devices.set(descUrl, {
      id: descUrl,
      name: (friendly ? friendly[1] : '') || 'DLNA 设备',
      descUrl,
      svc: services,
      avUrl,
      cmUrl,
      rcUrl: findCtl(xml, new URL(descUrl), 'RenderingControl'),
      lastSeen: Date.now(),
    });
    console.log('[DLNA] 发现渲染器:', devices.get(descUrl).name, '|', descUrl);
  } catch (e) {}
}

/* ---------------- SOAP 控制 ---------------- */
function escXml(s) {
  return String(s).replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&apos;'}[c]));
}
function devNameOf(url){
  for (const d of devices.values()) {
    if (d.avUrl === url || d.cmUrl === url || d.rcUrl === url) return d.name;
  }
  return '';
}
function soapErr(text){
  const code = /<errorCode>(\d+)<\/errorCode>/.exec(text);
  const desc = /<errorDescription>([^<]*)<\/errorDescription>/.exec(text);
  const fault = /<(?:s:)?faultstring>([\s\S]*?)<\//.exec(text);
  const snippet = text.replace(/\s+/g, ' ').slice(0, 260);
  return { code: code ? code[1] : '', desc: desc ? desc[1] : '', fault: fault ? fault[1].trim() : '', snippet };
}
async function soap(url, svc, action, args) {
  if (!url) throw new Error('no control url for ' + action);
  const ns = 'urn:schemas-upnp-org:service:' + svc + ':1';
  let a = '';
  for (const [k, v] of Object.entries(args || {})) a += `<${k}>${v}</${k}>`;
  const body =
    `<?xml version="1.0" encoding="utf-8"?>` +
    `<s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/" s:encodingStyle="http://schemas.xmlsoap.org/soap/encoding/">` +
    `<s:Body><u:${action} xmlns:u="${ns}">${a}</u:${action}></s:Body></s:Envelope>`;
  const tag = devNameOf(url);
  const dev = tag ? ` [${tag}]` : '';
  let res;
  try {
    res = await fetch(url, {
      method: 'POST',
      signal: AbortSignal.timeout(5000),
      headers: { 'Content-Type': 'text/xml; charset="utf-8"', SOAPACTION: `"${ns}#${action}"` },
      body,
    });
  } catch (e) {
    console.warn('[DLNA] ' + action + ' 请求异常:' + dev, e && e.message);
    throw e;
  }
  const text = await res.text();
  if (!res.ok) {
    const e = soapErr(text);
    console.warn('[DLNA] ' + action + ' 失败:' + dev, res.status, e.code, e.desc, e.fault ? 'fault=' + e.fault : '', '| body:', e.snippet);
    /* 关键：设备错误必须抛错，调用方才能停止流程并如实上报 */
    throw new Error(action + ' ' + res.status + (e.code ? ' ' + e.code : '') + (e.desc ? ' ' + e.desc : '') + (e.fault ? ' ' + e.fault : '') + dev);
  }
  console.log('[DLNA] ' + action + ' → OK' + dev);
  return text;
}
function hms(sec) {
  sec = Math.max(0, Math.floor(sec));
  const h = Math.floor(sec / 3600), m = Math.floor((sec % 3600) / 60), s = sec % 60;
  return String(h).padStart(2,'0') + ':' + String(m).padStart(2,'0') + ':' + String(s).padStart(2,'0');
}

/* ---------------- HTTP 服务 ---------------- */
function readBody(req) {
  return new Promise((res, rej) => {
    const cs = [];
    req.on('data', c => cs.push(c));
    req.on('end', () => res(Buffer.concat(cs)));
    req.on('error', rej);
  });
}
const send = (res, code, obj) => {
  res.writeHead(code, {
    'Content-Type': 'application/json',
    'Access-Control-Allow-Origin': '*',
    'Access-Control-Allow-Methods': 'GET,POST,OPTIONS',
    'Access-Control-Allow-Headers': '*',
  });
  res.end(JSON.stringify(obj));
};

const server = createServer(async (req, res) => {
  const u = new URL(req.url, 'http://x');
  if (req.method === 'OPTIONS') {
    res.writeHead(204, { 'Access-Control-Allow-Origin':'*','Access-Control-Allow-Methods':'GET,POST,OPTIONS','Access-Control-Allow-Headers':'*' });
    res.end();
    return;
  }
  try {
    if (u.pathname === '/api/devices') {
      send(res, 200, { devices: [...devices.values()].map(d => ({
        id: d.id, name: d.name, ip: new URL(d.descUrl).hostname, av: !!d.avUrl, rc: !!d.rcUrl,
        svc: d.svc || [],
      })) });
      return;
    }
    if (u.pathname === '/api/selfcheck') {
      send(res, 200, { lanIp: LAN_IP, port: PORT, pid: process.pid });
      return;
    }
    if (u.pathname === '/api/ping') { send(res, 200, { ok: true }); return; }
    if (u.pathname === '/api/discover') { discover(); send(res, 200, { ok: true }); return; }

    /* 网桥服务控制（页面「数据」面板）：status / stop / restart。
       重启 = 拉一个脱离的 Node 子进程（同一脚本/端口/环境）再退出自己；manage.cmd 按端口找 PID，兼容 */
    if (u.pathname === '/api/control') {
      let body = {};
      try { body = JSON.parse((await readBody(req)).toString('utf8') || '{}'); } catch (e) {}
      const act = body.action;
      if (act === 'status') {
        send(res, 200, { ok: true, pid: process.pid, port: PORT, lanIp: LAN_IP, uptime: Math.round(process.uptime()) });
        return;
      }
      if (act === 'stop') {
        console.log('[control] 收到停止指令，网桥即将退出');
        send(res, 200, { ok: true, action: 'stop' });
        setTimeout(() => process.exit(0), 100);
        return;
      }
      if (act === 'restart') {
        console.log('[control] 收到重启指令，拉起新进程后退出');
        /* 实测结论（本机多次验证）：Windows 下父进程退出时，凡附着控制台的子进程（stdio inherit / cmd start /
           wscript）都会被杀，唯一能存活的是 detached:true + stdio:'ignore'（纯后台，无窗口）。
           窗口代价换可靠性：重启后网桥以后台方式运行，页面「数据」面板显示状态、可停止。
           端口竞争由启动时的 EADDRINUSE 自动重试兜底（旧进程约 150ms 后释放端口） */
        const child = spawn(process.execPath, [fileURLToPath(import.meta.url)], {
          detached: true, stdio: 'ignore', windowsHide: true, cwd: APP_DIR, env: process.env,
        });
        child.unref();
        send(res, 200, { ok: true, action: 'restart', pid: child.pid });
        setTimeout(() => process.exit(0), 150);
        return;
      }
      send(res, 400, { error: 'unknown action: ' + act });
      return;
    }

    /* 歌词代理（v2.35 起）：页面直连 lrclib.net 失败时的兜底——网桥服务端拉取并转发，不缓存不存储。
       v2.37：返回候选列表 results（供页面手动选择歌词版本）。
       v2.43.24：多源并行搜索——lrclib.net（同步 LRC）→ 网易云音乐（LRC，中英文覆盖广）→
       lyrics.ovh（纯文本兜底），results 带 source 标记；每源 8s 超时，全部失败返回 found:false。
       （lrc.moe 实测已不可用，弃用） */
    if (u.pathname === '/api/lyrics') {
      const track = (u.searchParams.get('track') || '').slice(0, 200);
      const artist = (u.searchParams.get('artist') || '').slice(0, 200);
      const dur = u.searchParams.get('duration') || '';
      if (!track) { send(res, 400, { error: 'track required' }); return; }
      const results = [];
      const seen = new Set();
      const push = (title, artist2, duration, lyrics, source) => {
        if (!lyrics || typeof lyrics !== 'string') return;
        lyrics = lyrics.trim();
        if (!lyrics) return;
        const key = lyrics.slice(0, 120);
        if (seen.has(key)) return;
        seen.add(key);
        results.push({ title: title || track, artist: artist2 || artist || '', duration: duration || 0, lyrics, source });
      };
      const withTimeout = (ms) => {
        const c = new AbortController();
        const t = setTimeout(() => c.abort(), ms);
        return { signal: c.signal, done: () => clearTimeout(t) };
      };
      const tasks = [];
      /* 源1：lrclib.net（首选，带时间戳） */
      tasks.push((async () => {
        const { signal, done } = withTimeout(8000);
        try {
          const url = 'https://lrclib.net/api/search?track_name=' + encodeURIComponent(track) +
            (artist ? '&artist_name=' + encodeURIComponent(artist) : '') +
            (dur ? '&duration=' + encodeURIComponent(dur) : '');
          const r = await fetch(url, { headers: { 'User-Agent': 'LUMEN-Player/1.0' }, signal });
          if (r.ok) {
            const arr = await r.json();
            (Array.isArray(arr) ? arr : []).slice(0, 6).forEach(x => {
              if (x && (x.syncedLyrics || x.plainLyrics))
                push(x.trackName || '', x.artistName || '', x.duration || 0, x.syncedLyrics || x.plainLyrics || '', 'lrclib');
            });
          }
        } catch (e) { /* 源失败静默，继续其他源 */ } finally { done(); }
      })());
      /* 源2：网易云音乐（公开接口，中英文覆盖广；需 Referer/Cookie 头，网桥端无 CORS 限制） */
      tasks.push((async () => {
        const { signal, done } = withTimeout(8000);
        try {
          const hdrs = { 'Referer': 'https://music.163.com', 'Cookie': 'appver=2.0.2', 'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)' };
          const q = (artist ? artist + ' ' : '') + track;
          const r = await fetch('https://music.163.com/api/search/get/web?s=' + encodeURIComponent(q) + '&type=1&limit=5', { headers: hdrs, signal });
          if (r.ok) {
            const j = await r.json();
            const songs = (j && j.result && j.result.songs) || [];
            const picked = songs[0];
            if (picked && picked.id) {
              const r2 = await fetch('https://music.163.com/api/song/lyric?id=' + picked.id + '&lv=1&kv=1&tv=-1', { headers: hdrs, signal });
              if (r2.ok) {
                const j2 = await r2.json();
                const lrc = j2 && j2.lrc && j2.lrc.lyric;
                if (lrc) push(picked.name || '', (picked.artists || []).map(a => a.name).join(', '), Math.round((picked.duration || 0) / 1000), lrc, 'netease');
              }
            }
          }
        } catch (e) { /* 静默 */ } finally { done(); }
      })());
      /* 源3：lyrics.ovh（纯文本兜底，需 artist） */
      if (artist) {
        tasks.push((async () => {
          const { signal, done } = withTimeout(8000);
          try {
            const r = await fetch('https://api.lyrics.ovh/v1/' + encodeURIComponent(artist) + '/' + encodeURIComponent(track), { signal });
            if (r.ok) {
              const j = await r.json();
              if (j && j.lyrics) push(track, artist, 0, j.lyrics, 'lyrics.ovh');
            }
          } catch (e) { /* 静默 */ } finally { done(); }
        })());
      }
      await Promise.allSettled(tasks);
      /* 优先级排序：lrclib > netease > lyrics.ovh */
      const rank = { lrclib: 0, netease: 1, 'lyrics.ovh': 2 };
      results.sort((a, b) => (rank[a.source] ?? 9) - (rank[b.source] ?? 9));
      send(res, 200, { ok: true, found: results.length > 0, results: results.slice(0, 8) });
      return;
    }

    /* NAS / DLNA 媒体服务器 */
    if (u.pathname === '/api/servers') {
      send(res, 200, { servers: [...servers.values()].map(s => ({
        id: s.id, name: s.name, ip: new URL(s.descUrl).hostname, cd: !!s.cdUrl, cdUrl: s.cdUrl,
      })) });
      return;
    }
    if (u.pathname === '/api/browse') {
      const s = servers.get(u.searchParams.get('serverId'));
      if (!s || !s.cdUrl) { send(res, 404, { error: 'server not found' }); return; }
      const objectId = u.searchParams.get('objectId') || '0';
      const start = +(u.searchParams.get('start') || 0);
      const count = +(u.searchParams.get('count') || 300);
      const resp = await soap(s.cdUrl, 'ContentDirectory', 'Browse', {
        ObjectID: objectId,
        BrowseFlag: 'BrowseDirectChildren',
        Filter: '*',
        StartingIndex: start,
        RequestedCount: count,
        SortCriteria: '',
      });
      const total = /<TotalMatches>(\d+)<\/TotalMatches>/.exec(resp);
      let didl = '';
      const rt = /<Result\b[^>]*>([\s\S]*?)<\/Result>/.exec(resp);
      if (rt) {
        const raw = rt[1];
        try {
          if (/^[A-Za-z0-9+/=\s]+$/.test(raw)) {
            const d = Buffer.from(raw.replace(/\s+/g, ''), 'base64').toString('utf8');
            if (d.indexOf('<') >= 0) didl = d;
          }
        } catch (e) {}
        if (!didl) didl = raw;
        try {
          if (didl.indexOf('<') < 0 && didl.indexOf('%') >= 0) {
            const d = decodeURIComponent(didl);
            if (d.indexOf('<') >= 0) didl = d;
          }
        } catch (e) {}
        /* Lyrion/LMS 等服务器返回 XML 实体转义的 DIDL（&lt;…&gt;） */
        if (didl.indexOf('<') < 0 && didl.indexOf('&lt;') >= 0) {
          didl = didl.replace(/&lt;/g, '<').replace(/&gt;/g, '>')
                     .replace(/&quot;/g, '"').replace(/&apos;/g, "'").replace(/&amp;/g, '&');
        }
      }
      const items = [];
      if (didl) {
        let m;
        const reC = /<container\b([^>]*)>([\s\S]*?)<\/container>/g;
        while ((m = reC.exec(didl))) {
          const id = /id="([^"]*)"/.exec(m[1]);
          const title = /<dc:title>([^<]*)<\/dc:title>/.exec(m[2]);
          if (id) items.push({ id: id[1], title: (title ? title[1] : '未命名').trim(), isDir: true });
        }
        const reI = /<item\b([^>]*)>([\s\S]*?)<\/item>/g;
        while ((m = reI.exec(didl))) {
          const id = /id="([^"]*)"/.exec(m[1]);
          if (!id) continue;
          const title = /<dc:title>([^<]*)<\/dc:title>/.exec(m[2]);
          const cls = /<upnp:class>([^<]*)<\/upnp:class>/.exec(m[2]);
          const isAudioItem = cls && /audioItem/.test(cls[1]);
          let chosen = null;
          const resRe = /<res\b([^>]*)>([^<]*)<\/res>/g;
          let rm;
          while ((rm = resRe.exec(m[2]))) {
            const proto = /protocolInfo="([^"]*)"/.exec(rm[1]) ? /protocolInfo="([^"]*)"/.exec(rm[1])[1] : '';
            if (!chosen) chosen = { url: rm[2], proto };
            if (/audio\//.test(proto)) { chosen = { url: rm[2], proto }; break; }
          }
          if (chosen) {
            items.push({
              id: id[1], title: (title ? title[1] : '未命名').trim(),
              isDir: false, url: chosen.url, proto: chosen.proto,
              audio: isAudioItem || /audio\//.test(chosen.proto),
            });
          }
        }
      }
      send(res, 200, { total: total ? +total[1] : items.length, items });
      return;
    }
    /* 代理流：浏览器(file://)无法直连 NAS(无 CORS)，经网桥转发，支持 Range */
    if (u.pathname === '/api/proxy') {
      const target = u.searchParams.get('url');
      if (!target) { send(res, 400, { error: 'no url' }); return; }
      try {
        const headers = {};
        if (req.headers.range) headers.Range = req.headers.range;
        const up = await fetch(target, { headers, redirect: 'follow' });
        res.writeHead(up.status, {
          'Content-Type': up.headers.get('content-type') || 'application/octet-stream',
          'Content-Length': up.headers.get('content-length') || '',
          'Accept-Ranges': up.headers.get('accept-ranges') || 'bytes',
          'Content-Range': up.headers.get('content-range') || '',
          'Access-Control-Allow-Origin': '*',
        });
        Readable.fromWeb(up.body).pipe(res);
      } catch (e) {
        send(res, 502, { error: 'proxy failed: ' + ((e && e.message) || '') });
      }
      return;
    }

    if (u.pathname === '/api/register') {
      const name = u.searchParams.get('name') || 'media';
      const type = u.searchParams.get('type') || 'audio/mpeg';
      const ext = (u.searchParams.get('ext') || '').replace(/[^a-z0-9]/gi, '') || 'bin';
      await mkdir(MEDIA_DIR, { recursive: true });
      const id = 'm' + (++mediaSeq);
      const file = join(MEDIA_DIR, id + '.bin');
      /* 流式落盘：GB 级 DSD 文件不整包进内存（readBody 会把整个请求体拼成 Buffer，
         1GB 文件直接吃满内存导致桥/页面崩溃） */
      let aborted = false;
      const ws = createWriteStream(file);
      req.on('aborted', () => { aborted = true; try { ws.destroy(); } catch (e) {} });
      req.pipe(ws);
      try {
        await new Promise((res2, rej2) => { ws.on('finish', res2); ws.on('error', rej2); });
      } catch (e) {
        try { ws.destroy(); } catch (e2) {}
        unlink(file).catch(() => {});
        send(res, 500, { error: 'write failed' });
        return;
      }
      if (aborted) { unlink(file).catch(() => {}); return; }
      let size = 0;
      try { size = (await stat(file)).size; } catch (e) {}
      if (!size) { unlink(file).catch(() => {}); send(res, 400, { error: 'empty body' }); return; }
      media.set(id, { path: file, size, type, name, ext });
      console.log('[DLNA] 注册媒体', name, '(' + (size / 1048576).toFixed(1) + ' MB, .' + ext + ')');
      /* 带扩展名的 URL：多数 DLNA 渲染器按 URL 后缀判断解码器 */
      send(res, 200, { id, url: `${BASE}/media/${id}.${ext}` });
      return;
    }
    if (u.pathname === '/api/unregister') {
      const id = u.searchParams.get('id');
      const m = media.get(id);
      if (m) { media.delete(id); unlink(m.path).catch(() => {}); }
      send(res, 200, { ok: true });
      return;
    }

    /* v2.43.65 封面托管：页面上传封面小图（Blob），返回渲染器(海贝)可达的 http URL（DIDL albumArtURI 用） */
    if (u.pathname === '/api/cover') {
      try {
        const buf = await readBody(req);
        if (!buf || !buf.length) { send(res, 400, { error: 'empty cover' }); return; }
        const id = 'c' + (++coverSeq);
        covers.set(id, buf);
        console.log('[DLNA] 注册封面', id, '(' + buf.length + ' B)');
        send(res, 200, { ok: true, url: `${BASE}/media/cover/${id}` });
      } catch (e) { send(res, 500, { error: String((e && e.message) || e) }); }
      return;
    }
    const coverMatch = /^\/media\/cover\/(\w+)$/.exec(u.pathname);
    if (coverMatch) {
      const c = covers.get(coverMatch[1]);
      if (!c) { send(res, 404, { error: 'cover not found' }); return; }
      res.writeHead(200, { 'Content-Type': 'image/jpeg', 'Content-Length': c.length, 'Cache-Control': 'no-store' });
      res.end(c);
      return;
    }

    const mediaMatch = /^\/media\/(\w+)(?:\.(\w+))?$/.exec(u.pathname);
    if (mediaMatch) {
      const m = media.get(mediaMatch[1]);
      if (!m) {
        console.log(`[DLNA] 媒体请求 ${mediaMatch[1]} ${req.method} → 404（未注册）`);
        send(res, 404, { error: 'media not found' });
        return;
      }
      const st = await stat(m.path);
      const total = st.size;
      const range = req.headers.range;
      let start = 0, end = total - 1, code = 200;
      if (range) {
        const r = /bytes=(\d*)-(\d*)/.exec(range);
        if (r && r[1] !== '') {
          start = +r[1];
          if (r[2] !== '') end = Math.min(+r[2], total - 1);
          code = 206;
        }
      }
      console.log(`[DLNA] 媒体请求 ${mediaMatch[1]}.${m.ext} ${req.method} ${m.type} range=${range || '-'} → ${code} ${end - start + 1}B/${total}B${req.headers['user-agent'] ? ' ua=' + req.headers['user-agent'].slice(0, 40) : ''}`);
      res.writeHead(code, {
        'Content-Type': m.type, 'Content-Length': end - start + 1, 'Accept-Ranges': 'bytes',
        'Content-Range': `bytes ${start}-${end}/${total}`, 'Access-Control-Allow-Origin': '*',
      });
      createReadStream(m.path, { start, end }).pipe(res);
      return;
    }

    if (req.method === 'POST') {
      let body = {};
      try { body = JSON.parse((await readBody(req)).toString('utf8') || '{}'); } catch (e) {}
      const d = body.deviceId ? devices.get(body.deviceId) : null;
      if (u.pathname === '/api/play' && d) {
        const mm2 = /\/media\/(\w+)/.exec(body.url || '');
        const m = mm2 ? media.get(mm2[1]) : null;
        const type = body.type || (m ? m.type : 'audio/mpeg');
        /* WAV(LPCM) 用 DLNA 标准 protocolInfo，严格渲染器只认这个 */
        const proto = /^audio\/wav$/.test(type) ? 'audio/L16;rate=44100;channels=2' : type;
        /* v2.43.68 最终回退：海贝对 DIDL 里的 upnp:artist/album/albumArtURI 一律不认（只要出现就整个元数据失效、
           连 dc:title 都不显示）——实测确认这是海贝渲染器对临时 URL 推送的兼容限制，只能显示歌名。
           保持极简形式（dc:title + res），投屏显示歌名最稳。 */
        const meta =
          `<DIDL-Lite xmlns:dc="http://purl.org/dc/elements/1.1/" xmlns:upnp="urn:schemas-upnp-org:metadata-1-0/upnp/" xmlns="urn:schemas-upnp-org:metadata-1-0/DIDL-Lite/">` +
          `<item id="0" parentID="-1" restricted="1"><dc:title>${escXml(body.title || '')}</dc:title>` +
          `<res protocolInfo="http-get:*:${proto}:*">${body.url}</res></item></DIDL-Lite>`;
        /* 切歌前先 Stop，避免部分渲染器报"状态不允许" */
        try { await soap(d.avUrl, 'AVTransport', 'Stop', { InstanceID: d.instance || 0 }); } catch (e) {}
        /* 注意：Stop 后立即查状态不可靠（upmpdcli 上报有延迟，健康时也会短暂显示
           PAUSED_PLAYBACK/TRANSITIONING）——卡死判定放在 SetAVTransportURI 全部失败之后 */
        /* 部分设备需要先 PrepareForConnection 取得实例 ID */
        let instance = d.instance || 0;
        if (d.cmUrl) {
          try {
            const prep = await soap(d.cmUrl, 'ConnectionManager', 'PrepareForConnection', {
              RemoteProtocolInfo: `http-get:*:${proto}:*`,
              PeerConnectionManager: '',
              PeerConnectionID: -1,
              Direction: 'Input',
            });
            const avt = /<AVTransportID>(\d+)<\/AVTransportID>/.exec(prep);
            if (avt) instance = +avt[1];
          } catch (e) { instance = 0; } /* 不支持的设备回退 InstanceID 0 */
        }
        d.instance = instance;
        /* SetAVTransportURI：记住"形式"而非整串 DIDL（整串里嵌着上一首的媒体 URL，
           渲染器按 DIDL <res> 的 URL 拉流，直接复用旧串会导致拉上一首 → 404 无声）；
           每次都用当前 URL 按记忆的形式重建 */
        const emptyDIDL = '<DIDL-Lite xmlns="urn:schemas-upnp-org:metadata-1-0/DIDL-Lite/"></DIDL-Lite>';
        const mk = (style) => style === 'enc' ? encodeURIComponent(meta) : style === 'esc' ? escXml(meta) : style === 'empty' ? '' : emptyDIDL;
        const attempts = [];
        if (d.uriStyle !== undefined) attempts.push([d.uriInst || 0, mk(d.uriStyle), d.uriStyle]);
        attempts.push([instance, encodeURIComponent(meta), 'enc'], [instance, '', 'empty'], [instance, escXml(meta), 'esc']);
        if (instance !== 0) attempts.push([0, encodeURIComponent(meta), 'enc']);
        attempts.push([0, emptyDIDL, 'min']);
        let lastErr = null, ok = false, okInst = 0, okStyle = 'min';
        for (const [inst, md, style] of attempts) {
          try {
            await soap(d.avUrl, 'AVTransport', 'SetAVTransportURI', {
              InstanceID: inst, CurrentURI: body.url, CurrentURIMetaData: md,
            });
            ok = true; okInst = inst; okStyle = style;
            break;
          } catch (e) { lastErr = e; }
        }
        if (!ok) {
          /* 全部 SetAVTransportURI 失败：再查一次状态，若确实卡死（非 STOPPED）给出明确提示 */
          try {
            const st2 = await soap(d.avUrl, 'AVTransport', 'GetTransportInfo', { InstanceID: d.instance || 0 });
            const stName = /<CurrentTransportState[^>]*>(\w+)<\/CurrentTransportState>/.exec(st2);
            if (stName && stName[1] !== 'STOPPED') {
              console.warn(`[DLNA] ⚠ 渲染器状态异常（${stName[1]}）：SetAVTransportURI 全部失败 — 播放器进程可能已冻结，请重启达菲播放器/系统后再试`);
              const e2 = new Error(`SetAVTransportURI 全部被拒，且渲染器状态卡在 ${stName[1]} — 请重启达菲播放器/系统`);
              e2.rendererStuck = true;
              throw e2;
            }
          } catch (e3) {
            if (e3 && e3.rendererStuck) throw e3; /* 卡死：上报明确原因 */
            /* 状态查询失败：抛原始错误 */
          }
          throw lastErr;
        }
        d.instance = okInst;
        d.uriStyle = okStyle;
        d.uriInst = okInst;
        console.log(`[DLNA] SetAVTransportURI → OK [${d.name}] inst=${okInst} style=${okStyle} meta=${mk(okStyle).length}B url=${body.url.slice(0, 80)}`);
        await soap(d.avUrl, 'AVTransport', 'Play', { InstanceID: okInst, Speed: 1 });
        send(res, 200, { ok: true, instance: okInst });
        return;
      }
      if (u.pathname === '/api/pause' && d) { await soap(d.avUrl, 'AVTransport', 'Pause', { InstanceID: d.instance || 0 }); send(res, 200, { ok: true }); return; }
      if (u.pathname === '/api/resume' && d) { await soap(d.avUrl, 'AVTransport', 'Play', { InstanceID: d.instance || 0, Speed: 1 }); send(res, 200, { ok: true }); return; }
      if (u.pathname === '/api/stop' && d) { await soap(d.avUrl, 'AVTransport', 'Stop', { InstanceID: d.instance || 0 }); send(res, 200, { ok: true }); return; }
      if (u.pathname === '/api/seek' && d) { await soap(d.avUrl, 'AVTransport', 'Seek', { InstanceID: d.instance || 0, Unit: 'REL_TIME', Target: hms(body.positionSec || 0) }); send(res, 200, { ok: true }); return; }
      if (u.pathname === '/api/volume' && d && d.rcUrl) {
        await soap(d.rcUrl, 'RenderingControl', 'SetVolume', { InstanceID: 0, Channel: 'Master', DesiredVolume: Math.max(0, Math.min(100, body.volume ?? 50)) });
        send(res, 200, { ok: true });
        return;
      }
      if (['/api/play','/api/pause','/api/resume','/api/stop','/api/seek','/api/volume'].includes(u.pathname)) {
        send(res, 404, { error: 'device not found' });
        return;
      }
    }

    if (u.pathname === '/api/status') {
      const d = devices.get(u.searchParams.get('deviceId'));
      if (!d) { send(res, 404, { error: 'device not found' }); return; }
      const info = await soap(d.avUrl, 'AVTransport', 'GetTransportInfo', { InstanceID: d.instance || 0 });
      const st = /<CurrentTransportState>(\w+)<\/CurrentTransportState>/.exec(info);
      let pos = 0, dur = 0;
      try {
        const pi = await soap(d.avUrl, 'AVTransport', 'GetPositionInfo', { InstanceID: d.instance || 0 });
        const rt = /<RelTime>(\d+):(\d+):(\d+)<\/RelTime>/.exec(pi);
        const td = /<TrackDuration>(\d+):(\d+):(\d+)<\/TrackDuration>/.exec(pi);
        if (rt) pos = +rt[1] * 3600 + +rt[2] * 60 + +rt[3];
        if (td) dur = +td[1] * 3600 + +td[2] * 60 + +td[3];
      } catch (e) {}
      send(res, 200, { state: st ? st[1] : 'STOPPED', pos, dur });
      return;
    }

    /* 可选：托管播放器本体（页面已改名为 LumenPlayer.html，/index.html 作为别名兼容旧书签） */
    if (u.pathname === '/' || u.pathname === '/index.html' || u.pathname === '/LumenPlayer.html') {
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Access-Control-Allow-Origin': '*' });
      createReadStream(join(APP_DIR, 'LumenPlayer.html')).pipe(res);
      return;
    }
    send(res, 404, { error: 'not found' });
  } catch (e) {
    send(res, 500, { error: String((e && e.message) || e) });
  }
});

/* 端口占用重试：网页「重启」时旧进程约 150ms 后才释放端口，新进程先到会撞 EADDRINUSE——
   自动重试 8 次（每次间隔 400ms，共约 3 秒窗口），扛过重启竞态；仍失败才按原逻辑报错退出 */
let bindTries = 0;
server.on('error', (e) => {
  if (e && e.code === 'EADDRINUSE') {
    if (bindTries++ < 8) {
      console.log(`[启动] 端口 ${PORT} 正被占用（可能旧进程尚未释放），400ms 后重试（${bindTries}/8）`);
      setTimeout(() => server.listen(PORT, '0.0.0.0'), 400);
      return;
    }
    console.error('');
    console.error('┌──────────────────────────────────────────────────────────');
    console.error('│ 端口 ' + PORT + ' 已被占用 —— 网桥可能已经在运行。');
    console.error('│ 解决 1) 关闭已有进程后重试:');
    console.error('│        netstat -ano | findstr ' + PORT);
    console.error('│        taskkill /PID <上面的PID> /F');
    console.error('│ 解决 2) 换端口启动（播放器会自动探测 46300/46301/46302）:');
    console.error('│        set LUMEN_DLNA_PORT=46301 && node dlna-bridge.mjs');
    console.error('└──────────────────────────────────────────────────────────');
    process.exit(1);
    return;
  }
  throw e;
});

server.listen(PORT, '0.0.0.0', () => {
  console.log('┌───────────────────────────────────────────────');
  console.log('│ LUMEN DLNA 投屏网桥已启动');
  console.log(`│ 本机页面 : http://127.0.0.1:${PORT}/`);
  console.log(`│ 媒体地址 : ${BASE}/media/<id>`);
  console.log(`│ 防火墙   : 若设备能发现但无声，请放行入站端口 ${PORT}`);
  console.log(`│           管理员运行: netsh advfirewall firewall add rule`);
  console.log(`│           name="LUMEN DLNA" dir=in action=allow protocol=TCP localport=${PORT}`);
  console.log('│ 提示     : 保持本窗口运行，播放器内点「投屏」即可');
  console.log('└───────────────────────────────────────────────');
  discover();
  setInterval(discover, 30000);
});
