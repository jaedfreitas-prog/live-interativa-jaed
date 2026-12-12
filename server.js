// Plataforma Live Interativa da Jaed
// Conecta na live do TikTok pelo @ (sem senha), lê presentes/comentários/curtidas
// em tempo real e manda para a tela do jogo via WebSocket.
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');
const { TikTokLiveConnection, WebcastEvent } = require('tiktok-live-connector');

const PORT = process.env.PORT || 3000;
const clients = new Set();
let connection = null;
let currentUser = null;

function broadcast(obj) {
  const msg = JSON.stringify(obj);
  for (const ws of clients) if (ws.readyState === 1) ws.send(msg);
}

async function connectTikTok(username) {
  if (connection) { try { await connection.disconnect(); } catch {} connection = null; }
  currentUser = username.replace('@', '').trim();
  broadcast({ type: 'status', text: `Conectando em @${currentUser}...` });
  connection = new TikTokLiveConnection(currentUser, { processInitialData: false });

  connection.on(WebcastEvent.GIFT, d => {
    if (d.giftDetails?.giftType === 1 && !d.repeatEnd) return; // espera combo terminar
    broadcast({ type: 'gift', user: d.user?.uniqueId || 'alguém', nickname: d.user?.nickname || '',
      gift: d.giftDetails?.giftName || 'Presente', coins: (d.giftDetails?.diamondCount || 1) * (d.repeatCount || 1),
      avatar: d.user?.profilePictureUrl || '' });
  });
  connection.on(WebcastEvent.CHAT, d => broadcast({ type: 'chat', user: d.user?.uniqueId || '', nickname: d.user?.nickname || '', comment: d.comment || '', avatar: d.user?.profilePictureUrl || '' }));
  connection.on(WebcastEvent.LIKE, d => broadcast({ type: 'like', user: d.user?.uniqueId || '', count: d.likeCount || 1, total: d.totalLikeCount || 0 }));
  connection.on(WebcastEvent.FOLLOW, d => broadcast({ type: 'follow', user: d.user?.uniqueId || '', nickname: d.user?.nickname || '' }));
  connection.on(WebcastEvent.SHARE, d => broadcast({ type: 'share', user: d.user?.uniqueId || '' }));
  connection.on(WebcastEvent.MEMBER, d => broadcast({ type: 'join', user: d.user?.uniqueId || '', nickname: d.user?.nickname || '', avatar: d.user?.profilePictureUrl || '' }));
  connection.on(WebcastEvent.ROOM_USER, d => {
    const count = parseInt(d.totalUser || d.total || '0', 10);
    if (!Number.isNaN(count)) broadcast({ type: 'viewers', count });
  });
  connection.on(WebcastEvent.STREAM_END, () => broadcast({ type: 'status', text: 'A live terminou.' }));

  try {
    const state = await connection.connect();
    broadcast({ type: 'status', text: `Conectado na live de @${currentUser}! Sala ${state.roomId}` });
    return { ok: true };
  } catch (e) {
    broadcast({ type: 'status', text: `Não consegui conectar: ${e.message}. A live está no ar?` });
    return { ok: false, error: e.message };
  }
}

const server = http.createServer((req, res) => {
  if (req.url.startsWith('/connect')) {
    const u = new URL(req.url, 'http://x').searchParams.get('user') || '';
    connectTikTok(u).then(r => { res.writeHead(200, {'Content-Type':'application/json'}); res.end(JSON.stringify(r)); });
    return;
  }
  const pathname = new URL(req.url, 'http://x').pathname;
  const file = pathname === '/' ? 'index.html' : pathname.slice(1);
  const fp = path.join(__dirname, 'public', file);
  if (fs.existsSync(fp) && fs.statSync(fp).isFile()) {
    res.writeHead(200, {'Content-Type': file.endsWith('.html') ? 'text/html; charset=utf-8' : 'text/plain'});
    res.end(fs.readFileSync(fp));
  } else { res.writeHead(404); res.end('404'); }
});

const wss = new WebSocketServer({ server });
wss.on('connection', ws => { clients.add(ws); ws.on('close', () => clients.delete(ws));
  ws.send(JSON.stringify({ type: 'status', text: currentUser ? `Ouvindo @${currentUser}` : 'Digite seu @ e toque em Conectar' })); });

server.listen(PORT, () => console.log(`Live Interativa da Jaed em http://localhost:${PORT}`));
