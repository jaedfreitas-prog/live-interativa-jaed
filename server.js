// Plataforma Live Interativa da Jaed
// Conecta na live do TikTok pelo @ (sem senha), lê presentes/comentários/curtidas
// em tempo real e manda para a tela do jogo via WebSocket.
const http = require('http');
const fs = require('fs');
const path = require('path');
const WebSocket = require('ws');
const { WebSocketServer } = WebSocket;
const { TikTokLiveConnection, WebcastEvent } = require('tiktok-live-connector');

const PORT = process.env.PORT || 3000;

// ===== Multiusuário: uma sessão de live por usuário Pro =====
// Cada usuário conecta o próprio @ e recebe SÓ os eventos da live dele
// (sala WebSocket por userId). Limites protegem o servidor e o IP único:
// teto de lives simultâneas, 1 conexão TikTok por usuário, fila espaçada
// de conexões, backoff em erro, anti-flood de eventos e limpeza por
// inatividade. Configurável por variáveis de ambiente.
const MAX_LIVES = Math.max(1, Number(process.env.MAX_LIVES) || 60);
const LIVE_IDLE_MS = Math.max(60000, Number(process.env.LIVE_IDLE_MS) || 30 * 60 * 1000); // sem eventos
const LIVE_NO_CLIENT_MS = Math.max(30000, Number(process.env.LIVE_NO_CLIENT_MS) || 2 * 60 * 1000); // sem tela aberta
const CONNECT_SPACING_MS = Math.max(0, Number(process.env.CONNECT_SPACING_MS) || 1500); // respiro entre conexões TikTok (IP único)
const MAX_EVENTS_PER_SEC = Math.max(10, Number(process.env.MAX_EVENTS_PER_SEC) || 200);
const sessions = new Map(); // userId -> sessão
let lastConnectAt = 0;
let connectQueue = Promise.resolve();

function activeLiveCount() {
  let n = 0;
  for (const s of sessions.values()) if (s.connection || s.connecting) n++;
  return n;
}
function getSession(userId) {
  let s = sessions.get(userId);
  if (!s) {
    s = { userId, tiktokUser: null, connection: null, connecting: false,
      clients: new Set(), lastEventAt: Date.now(), noClientSince: null,
      failures: 0, cooldownUntil: 0, cleanupTimer: null,
      floodWindowStart: Date.now(), floodCount: 0, dropped: 0 };
    sessions.set(userId, s);
  }
  return s;
}
function sendToSession(s, obj) {
  const msg = JSON.stringify(obj);
  for (const ws of s.clients) if (ws.readyState === 1) { try { ws.send(msg); } catch {} }
}
// Anti-flood: teto de eventos/segundo por sessão; excesso é descartado
// (live gigante não derruba as outras). Presentes nunca são descartados
// antes de chat/curtida: eles têm prioridade dentro do teto.
function emitToSession(s, obj) {
  const now = Date.now();
  if (now - s.floodWindowStart >= 1000) { s.floodWindowStart = now; s.floodCount = 0; }
  s.floodCount++;
  if (s.floodCount > MAX_EVENTS_PER_SEC && obj.type !== 'gift' && obj.type !== 'status') { s.dropped++; return; }
  if (s.floodCount > MAX_EVENTS_PER_SEC * 2) { s.dropped++; return; }
  s.lastEventAt = now;
  sendToSession(s, obj);
}
async function disconnectSession(s, reason) {
  if (s.cleanupTimer) { clearTimeout(s.cleanupTimer); s.cleanupTimer = null; }
  const conn = s.connection;
  s.connection = null; s.connecting = false;
  if (conn) { try { await conn.disconnect(); } catch {} }
  if (reason) sendToSession(s, { type: 'status', text: reason });
}
function scheduleNoClientCleanup(s) {
  if (s.cleanupTimer) clearTimeout(s.cleanupTimer);
  s.noClientSince = Date.now();
  s.cleanupTimer = setTimeout(() => {
    if (s.clients.size === 0) {
      disconnectSession(s).finally(() => { if (s.clients.size === 0) sessions.delete(s.userId); });
    }
  }, LIVE_NO_CLIENT_MS);
  if (s.cleanupTimer.unref) s.cleanupTimer.unref();
}
// Varredura periódica: live sem eventos há muito tempo libera a vaga.
const idleSweeper = setInterval(() => {
  const now = Date.now();
  for (const s of [...sessions.values()]) {
    if ((s.connection || s.connecting) && now - s.lastEventAt > LIVE_IDLE_MS) {
      console.log('[live] sessão', s.userId, 'encerrada por inatividade');
      disconnectSession(s, 'Live encerrada por inatividade. Toque em Conectar para voltar.');
    }
    if (!s.connection && !s.connecting && s.clients.size === 0) sessions.delete(s.userId);
  }
}, 60000);
if (idleSweeper.unref) idleSweeper.unref();

// Mock SÓ para teste local automatizado (nunca definir em produção):
// emite um presente/comentário identificados pelo @ conectado.
class MockTikTokConnection extends require('events').EventEmitter {
  constructor(username) { super(); this.username = username; }
  async connect() {
    setTimeout(() => {
      this.emit(WebcastEvent.GIFT, { user: { uniqueId: 'fan_' + this.username, nickname: 'Fã de ' + this.username, profilePictureUrl: '' },
        giftDetails: { giftName: 'Rosa', diamondCount: 1, giftType: 0 }, repeatCount: 1, repeatEnd: true });
      this.emit(WebcastEvent.CHAT, { user: { uniqueId: 'fan_' + this.username, nickname: 'Fã', profilePictureUrl: '' },
        comment: 'oi da live de ' + this.username });
    }, 60);
    return { roomId: 'mock-' + this.username };
  }
  async disconnect() {}
}

async function connectTikTok(userId, username) {
  const s = getSession(userId);
  const clean = String(username || '').replace('@', '').trim().slice(0, 64);
  if (!clean) return { ok: false, status: 400, error: 'Digita seu @ do TikTok.' };
  const now = Date.now();
  if (now < s.cooldownUntil) {
    const secs = Math.ceil((s.cooldownUntil - now) / 1000);
    return { ok: false, status: 429, error: `Calma aí 💞 Tenta conectar de novo em ${secs}s.` };
  }
  // Teto de lives simultâneas (reconectar a própria não conta de novo).
  if (!s.connection && !s.connecting && activeLiveCount() >= MAX_LIVES) {
    return { ok: false, status: 429, error: 'A plataforma está cheia agora 😅 Tenta de novo em alguns minutos.' };
  }
  // 1 conexão por usuário: reconectar substitui a anterior.
  if (s.connection || s.connecting) await disconnectSession(s);
  s.tiktokUser = clean;
  s.connecting = true;
  s.lastEventAt = Date.now();
  sendToSession(s, { type: 'status', text: `Conectando em @${clean}...` });

  const connection = process.env.TIKTOK_MOCK === '1'
    ? new MockTikTokConnection(clean)
    : new TikTokLiveConnection(clean, { processInitialData: false });
  s.connection = connection;
  const alive = () => s.connection === connection;

  connection.on(WebcastEvent.GIFT, d => {
    if (!alive()) return;
    if (d.giftDetails?.giftType === 1 && !d.repeatEnd) return; // espera combo terminar
    emitToSession(s, { type: 'gift', user: d.user?.uniqueId || 'alguém', nickname: d.user?.nickname || '',
      gift: d.giftDetails?.giftName || 'Presente', coins: (d.giftDetails?.diamondCount || 1) * (d.repeatCount || 1),
      avatar: d.user?.profilePictureUrl || '' });
  });
  connection.on(WebcastEvent.CHAT, d => { if (alive()) emitToSession(s, { type: 'chat', user: d.user?.uniqueId || '', nickname: d.user?.nickname || '', comment: d.comment || '', avatar: d.user?.profilePictureUrl || '' }); });
  connection.on(WebcastEvent.LIKE, d => { if (alive()) emitToSession(s, { type: 'like', user: d.user?.uniqueId || '', nickname: d.user?.nickname || '', count: d.likeCount || 1, total: d.totalLikeCount || 0, avatar: d.user?.profilePictureUrl || '' }); });
  connection.on(WebcastEvent.FOLLOW, d => { if (alive()) emitToSession(s, { type: 'follow', user: d.user?.uniqueId || '', nickname: d.user?.nickname || '', avatar: d.user?.profilePictureUrl || '' }); });
  connection.on(WebcastEvent.SHARE, d => { if (alive()) emitToSession(s, { type: 'share', user: d.user?.uniqueId || '' }); });
  connection.on(WebcastEvent.MEMBER, d => { if (alive()) emitToSession(s, { type: 'join', user: d.user?.uniqueId || '', nickname: d.user?.nickname || '', avatar: d.user?.profilePictureUrl || '' }); });
  connection.on(WebcastEvent.ROOM_USER, d => {
    if (!alive()) return;
    const count = parseInt(d.totalUser || d.total || '0', 10);
    if (!Number.isNaN(count)) emitToSession(s, { type: 'viewers', count });
  });
  connection.on(WebcastEvent.STREAM_END, () => {
    if (!alive()) return;
    sendToSession(s, { type: 'status', text: 'A live terminou.' });
    disconnectSession(s);
  });

  // Fila global espaçada: muitas conexões ao mesmo tempo do mesmo IP
  // podem ser bloqueadas pelo TikTok; uma de cada vez, com respiro.
  const attempt = async () => {
    const wait = Math.max(0, lastConnectAt + CONNECT_SPACING_MS - Date.now());
    if (wait) await new Promise(r => setTimeout(r, wait));
    lastConnectAt = Date.now();
    return connection.connect();
  };
  const queued = connectQueue.then(attempt, attempt);
  connectQueue = queued.catch(() => {});

  try {
    const state = await queued;
    if (!alive()) return { ok: false, status: 409, error: 'Conexão substituída.' };
    s.connecting = false;
    s.failures = 0;
    s.lastEventAt = Date.now();
    sendToSession(s, { type: 'status', text: `Conectado na live de @${clean}! Sala ${state.roomId}` });
    console.log('[live] usuário', userId, 'conectado em @' + clean, `(${activeLiveCount()}/${MAX_LIVES} lives)`);
    return { ok: true, lives: activeLiveCount(), maxLives: MAX_LIVES };
  } catch (e) {
    if (alive()) { s.connection = null; s.connecting = false; }
    s.failures++;
    // Backoff exponencial por usuário: 5s, 10s, 20s... teto 5 min.
    s.cooldownUntil = Date.now() + Math.min(5 * 60 * 1000, 5000 * 2 ** (s.failures - 1));
    sendToSession(s, { type: 'status', text: `Não consegui conectar: ${e.message}. A live está no ar?` });
    return { ok: false, status: 502, error: e.message };
  }
}


// ===== Voz do Mestre: AntonioNeural (Edge TTS) gerada no servidor =====
const EDGE_TOKEN='6A5AA1D4EAFF4E9FB37E23D68491D6F4';
const _K=[0x428a2f98,0x71374491,0xb5c0fbcf,0xe9b5dba5,0x3956c25b,0x59f111f1,0x923f82a4,0xab1c5ed5,0xd807aa98,0x12835b01,0x243185be,0x550c7dc3,0x72be5d74,0x80deb1fe,0x9bdc06a7,0xc19bf174,0xe49b69c1,0xefbe4786,0x0fc19dc6,0x240ca1cc,0x2de92c6f,0x4a7484aa,0x5cb0a9dc,0x76f988da,0x983e5152,0xa831c66d,0xb00327c8,0xbf597fc7,0xc6e00bf3,0xd5a79147,0x06ca6351,0x14292967,0x27b70a85,0x2e1b2138,0x4d2c6dfc,0x53380d13,0x650a7354,0x766a0abb,0x81c2c92e,0x92722c85,0xa2bfe8a1,0xa81a664b,0xc24b8b70,0xc76c51a3,0xd192e819,0xd6990624,0xf40e3585,0x106aa070,0x19a4c116,0x1e376c08,0x2748774c,0x34b0bcb5,0x391c0cb3,0x4ed8aa4a,0x5b9cca4f,0x682e6ff3,0x748f82ee,0x78a5636f,0x84c87814,0x8cc70208,0x90befffa,0xa4506ceb,0xbef9a3f7,0xc67178f2];
const _H0=[0x6a09e667,0xbb67ae85,0x3c6ef372,0xa54ff53a,0x510e527f,0x9b05688c,0x1f83d9ab,0x5be0cd19];
const _HS=[0xfd9fbea2,0x91243ce7,0xbe499094,0xcd2e1e0a,0x6c006f49,0x04bd35ab,0xfeb0a7e4,0x03effbd2];
const _SCH=[0xeb24bf9e,0x1558691f,0xa0c09ee2,0x0cfa32ba,0xa622ee8c,0xd1dd9491,0xc0dd25a0,0xf9e70ab6,0xf0c31573,0x7058ce4e,0x7188e606,0x00e5ab33,0xd258b060,0x72766564];
const _rotr=(x,n)=>((x>>>n)|(x<<(32-n)))>>>0;
const _s0=x=>(_rotr(x,7)^_rotr(x,18)^(x>>>3))>>>0;
const _s1=x=>(_rotr(x,17)^_rotr(x,19)^(x>>>10))>>>0;
function _rounds(state,words,first){
  let[a,b,c,d,e,f,g,h]=state;
  const K=first===14?_K.map((v,i)=>i===14?0xc9dc06a7:v):_K;
  for(let i=first;i<64;i++){
    const S1=(_rotr(e,6)^_rotr(e,11)^_rotr(e,25))>>>0;
    const ch=((e&f)^(~e&g))>>>0;
    const t1=(h+S1+ch+K[i]+words[i])>>>0;
    const S0=(_rotr(a,2)^_rotr(a,13)^_rotr(a,22))>>>0;
    const maj=((a&b)^(a&c)^(b&c))>>>0;
    const t2=(S0+maj)>>>0;
    h=g;g=f;f=e;e=(d+t1)>>>0;d=c;c=b;b=a;a=(t1+t2)>>>0;
  }
  return[a,b,c,d,e,f,g,h];
}
function _expand(words,first){
  for(let i=first;i<64;i++)
    words[i]=(_s1(words[i-2])+words[i-7]+_s0(words[i-15])+words[i-16])>>>0;
}
function _shaInit(data){
  const words=new Array(14).fill(0);
  words.push(((data[0]<<16)|(data[1]<<8)|data[2])>>>0);
  words.push(((data[3]<<24)|(data[4]<<16)|(data[5]<<8)|data[6])>>>0);
  for(let i=16;i<30;i++){
    let v=_SCH[i-16];
    if(i-2>=14)v+=i===16?(_s1(words[i-2])^0x000b92c0)>>>0:_s1(words[i-2]);
    if(i-7>=14)v+=words[i-7];
    if(i-15>=14)v+=i===29?(_s0(words[i-15])^0x059c0b80)>>>0:_s0(words[i-15]);
    words.push(v>>>0);
  }
  words.push((_s1(words[28])+words[23]+_s0(words[15])+words[14]+0xc9dc06a7-_K[14])>>>0);
  _expand(words,31);
  const w=_rounds(_HS,words,14);
  return _H0.map((x,i)=>(x+w[i])>>>0);
}
function _shaDigest(data){
  const length=57+data.length;
  const padLen=((55-length)%64+64)%64;
  const padded=[...data.slice(7),0x80,...new Array(padLen).fill(0)];
  let bits=length*8;
  const lenBytes=new Array(8).fill(0);
  for(let i=7;i>=0;i--){lenBytes[i]=bits%256;bits=Math.floor(bits/256);}
  padded.push(...lenBytes);
  let state=_shaInit(data.slice(0,7));
  for(let off=0;off<padded.length;off+=64){
    const words=[];
    for(let i=0;i<16;i++){const j=off+i*4;words.push(((padded[j]<<24)|(padded[j+1]<<16)|(padded[j+2]<<8)|padded[j+3])>>>0);}
    _expand(words,16);
    const w=_rounds(state,words,0);
    state=state.map((x,i)=>(x+w[i])>>>0);
  }
  const out=[];
  for(const x of state)out.push((x>>>24)&255,(x>>>16)&255,(x>>>8)&255,x&255);
  return out;
}
const _rol16=x=>(((x<<16)|(x>>>16))>>>0);
const _mul=(a,b)=>Math.imul(a,b)>>>0;
function _cs64(data,digest){
  const le=o=>(digest[o]|(digest[o+1]<<8)|(digest[o+2]<<16)|(digest[o+3]<<24))>>>0;
  const keyA=(le(0)|1)>>>0,keyB=(le(4)|1)>>>0;
  const factors=[_mul(keyA,0x82893933),_mul(keyB,0x82893933)];
  const COEF=[[0xe82e91b1,0xb32700d0],[0x44de24c6,0x88dff51d],[0x3beb65bc,0x29514038],[0xc89c5933,0xb328cbdf],[0x8d1ec211,0xd405b4d5],[0x314ef5d5,0x26e55f3c],[0xe92491b1,0x607801c6],[0xf0a5b9d5,0x82b2c1fb],[0x06064cf3,0xfa51a3da],[0xda79fa60,0x207cc464],[0xbed20560,0x3c3c74f3],[0x89f9c9f8,0xd2d14b61],[0x35fa38c6,0xbb04a2c1],[0xcb49e3c6,0xc5626167]];
  const terms=COEF.map((c,i)=>_mul(c[0],factors[i%2]));
  const offsets=COEF.map(c=>c[1]);
  const raw=[0,...data];
  while(raw.length%4)raw.push(0);
  const words=[];
  for(let i=0;i<raw.length;i+=4)words.push((raw[i]|(raw[i+1]<<8)|(raw[i+2]<<16)|(raw[i+3]<<24))>>>0);
  if(words.length%2)words.push(0);
  words.forEach((word,index)=>{
    let term=_mul(word,index%2===0?keyA:keyB);
    let offset=_mul(_rol16(word),index%2===0?0xef0569fb:0xc31713db);
    if(index===0){term=(term+_mul(0xf2f90b1a,factors[0]))>>>0;offset=(offset+0x0b1a0000)>>>0;}
    terms.push(term);offsets.push(offset);
  });
  let swapAcc=0,swapLast=0,state=0,acc=0;
  for(let i=0;i<terms.length;i+=2){
    const x=terms[i],y=terms[i+1];
    let t=_rol16((offsets[i]+x)>>>0),q=_mul(t,0x76f50f34);
    swapAcc=(swapAcc+((_mul(_rol16(q),0xc3efea97)+q)>>>0))>>>0;
    t=_rol16((offsets[i+1]+y)>>>0);q=_mul(t,0x1881ce3c);
    swapLast=(_mul(_rol16(q),0x35bd1ec9)+q)>>>0;
    swapAcc=(swapAcc+swapLast)>>>0;
    state=_mul(state,keyA);state=(state+x)>>>0;
    state=_mul(_rol16(state),0xcf98b111);
    state=_mul(_rol16(state),0x87085b9f);
    state=_mul(_rol16(state),0x12ceb96d);
    state=_mul(_rol16(state),0x257e1d83);
    acc=(acc+state)>>>0;
    t=( _mul(state,keyB)+y)>>>0;
    t=_mul(_rol16(t),0xa27416f5);
    t=_mul(_rol16(t),0xd38396ff);
    state=_mul(_rol16(_mul(_rol16(t),0x7c932b89)),0xbfa49f69);
    acc=(acc+state)>>>0;
  }
  return[(swapLast^state)>>>0,(swapAcc^acc)>>>0];
}
function secMsGecV2(token,nowMs){
  let ticks=(nowMs===undefined?Date.now():nowMs)/1000+11644473600;
  ticks-=ticks%300;
  ticks*=1e7;
  const data=[...new TextEncoder().encode(ticks.toFixed(0)+token)];
  const digest=_shaDigest(data);
  const hex=a=>a.map(b=>b.toString(16).padStart(2,'0')).join('').toUpperCase();
  const cs=_cs64(data,digest);
  const csBytes=[];
  for(const x of cs)csBytes.push(x&255,(x>>>8)&255,(x>>>16)&255,(x>>>24)&255);
  return hex(csBytes)+'-'+hex(digest);
}
function edgeTimestamp(){const d=new Date(),p=n=>String(n).padStart(2,'0');
  return ['Sun','Mon','Tue','Wed','Thu','Fri','Sat'][d.getUTCDay()]+' '+['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec'][d.getUTCMonth()]+' '+p(d.getUTCDate())+' '+d.getUTCFullYear()+' '+p(d.getUTCHours())+':'+p(d.getUTCMinutes())+':'+p(d.getUTCSeconds())+' GMT+0000 (Coordinated Universal Time)';}
const escXml=t=>t.replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;').replace(/'/g,'&apos;');
const ttsCache=new Map(); // texto -> Buffer MP3 (cache simples, máx. 200 frases)

// Se houver proxy no ambiente (dev local), tunela o WSS via CONNECT; no Render conecta direto.
function ttsProxyAgent(){
  const proxy=process.env.HTTPS_PROXY||process.env.https_proxy;
  if(!proxy)return undefined;
  try{
    const https=require('https'),tls=require('tls');
    const pu=new URL(proxy);
    class ProxyAgent extends https.Agent{
      createConnection(opts,cb){
        const req=http.request({host:pu.hostname,port:pu.port||8080,method:'CONNECT',path:opts.host+':443'});
        req.on('connect',(res,socket)=>{
          const tlsSocket=tls.connect({socket,servername:opts.host},()=>cb(null,tlsSocket));
          tlsSocket.on('error',cb);
        });
        req.on('error',cb);req.end();
      }
    }
    return new ProxyAgent();
  }catch(e){return undefined;}
}
function edgeTTS(text){
  return new Promise((resolve,reject)=>{
    let settled=false;const parts=[];
    let gec='';try{gec=secMsGecV2(EDGE_TOKEN);}catch(e){}
    const cid=require('crypto').randomUUID().replace(/-/g,'');
    const url='wss://speech.platform.bing.com/consumer/speech/synthesize/readaloud/edge/v1?TrustedClientToken='+EDGE_TOKEN+'&ConnectionId='+cid+(gec?'&Sec-MS-GEC='+gec+'&Sec-MS-GEC-Version=2-143.0.3650.75':'');
    const ws=new WebSocket(url,{agent:ttsProxyAgent(),headers:{
      'User-Agent':'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/143.0.0.0 Safari/537.36 Edg/143.0.0.0',
      'Origin':'chrome-extension://jdiccldimpdaibmpdkjnbmckianbfold',
      'Accept-Encoding':'gzip, deflate, br',
      'Accept-Language':'pt-BR,pt;q=0.9,en;q=0.8'}});
    const fail=e=>{if(settled)return;settled=true;clearTimeout(timer);try{ws.close();}catch(_){}reject(e||new Error('edge'));};
    const timer=setTimeout(()=>fail(new Error('edge timeout')),12000);
    ws.on('error',fail);
    ws.on('open',()=>{
      ws.send('X-Timestamp:'+edgeTimestamp()+'\r\nContent-Type:application/json; charset=utf-8\r\nPath:speech.config\r\n\r\n'+JSON.stringify({context:{synthesis:{audio:{metadataoptions:{sentenceBoundaryEnabled:'false',wordBoundaryEnabled:'true'},outputFormat:'audio-24khz-48kbitrate-mono-mp3'}}}}));
      const ssml="<speak version='1.0' xmlns='http://www.w3.org/2001/10/synthesis' xml:lang='pt-BR'><voice name='pt-BR-AntonioNeural'><prosody pitch='+0Hz' rate='+0%' volume='+0%'>"+escXml(text)+"</prosody></voice></speak>";
      ws.send('X-RequestId:'+require('crypto').randomUUID().replace(/-/g,'')+'\r\nContent-Type:application/ssml+xml\r\nX-Timestamp:'+edgeTimestamp()+'Z\r\nPath:ssml\r\n\r\n'+ssml);
    });
    ws.on('message',(data,isBinary)=>{
      if(!isBinary){
        if(data.toString().includes('Path:turn.end')){if(settled)return;settled=true;clearTimeout(timer);try{ws.close();}catch(_){}
          const buf=Buffer.concat(parts);
          if(buf.length>500)resolve(buf);else reject(new Error('edge vazio'));}
        return;}
      if(data.length<2)return;
      const hlen=data.readUInt16BE(0);
      const head=data.slice(2,2+hlen).toString();
      if(head.includes('Path:audio'))parts.push(data.slice(2+hlen));
    });
    ws.on('close',()=>{if(!settled)fail(new Error('edge fechou'));});
  });
}
async function handleTTS(req,res){
  const text=(new URL(req.url,'http://x').searchParams.get('text')||'').trim().slice(0,300);
  if(!text){res.writeHead(400,{'Content-Type':'application/json'});res.end('{"error":"sem texto"}');return;}
  try{
    let buf=ttsCache.get(text);
    if(!buf){try{buf=await edgeTTS(text);}catch(e){buf=await edgeTTS(text);} // 1 nova tentativa
      if(ttsCache.size>=200)ttsCache.delete(ttsCache.keys().next().value);
      ttsCache.set(text,buf);}
    res.writeHead(200,{'Content-Type':'audio/mpeg','Content-Length':buf.length,'Cache-Control':'public, max-age=86400'});
    res.end(buf);
  }catch(e){
    console.error('TTS falhou:',e.message);
    res.writeHead(502,{'Content-Type':'application/json'});res.end('{"error":"tts indisponivel"}');
  }
}


// ===== Cadastro / login / admin (InterLive) =====
// Banco: Postgres (Neon) via DATABASE_URL. Sem DATABASE_URL, modo dev em
// memória só para teste local (dados somem ao reiniciar — produção usa banco).
const crypto = require('crypto');
const SESSION_SECRET = process.env.SESSION_SECRET || crypto.randomBytes(32).toString('hex');
if (!process.env.SESSION_SECRET) console.warn('[auth] SESSION_SECRET não definido — usando segredo temporário (sessões caem ao reiniciar). Defina no Render.');
const SESSION_MS = 30 * 24 * 60 * 60 * 1000;
let sql = null;
const memUsers = new Map(); let memNextId = 1;
const memProcessedPayments = new Set(); // paymentIds do MP já convertidos em Pro (dev)
const lastSeen = new Map(); // userId -> timestamp (online no painel admin)
let dbReady = false;

async function initDB() {
  if (process.env.DATABASE_URL) {
    const { neon } = require('@neondatabase/serverless');
    sql = neon(process.env.DATABASE_URL);
    await sql`CREATE TABLE IF NOT EXISTS users (
      id SERIAL PRIMARY KEY,
      nome TEXT NOT NULL,
      email TEXT UNIQUE NOT NULL,
      senha_hash TEXT NOT NULL,
      status TEXT NOT NULL DEFAULT 'ativo',
      admin BOOLEAN NOT NULL DEFAULT FALSE,
      criado_em TIMESTAMPTZ NOT NULL DEFAULT now())`;
    await sql`ALTER TABLE users ADD COLUMN IF NOT EXISTS pro BOOLEAN NOT NULL DEFAULT FALSE`;
    await sql`ALTER TABLE users ADD COLUMN IF NOT EXISTS pro_ate TIMESTAMPTZ`;
    await sql`ALTER TABLE users ADD COLUMN IF NOT EXISTS mp_ref TEXT`;
    await sql`CREATE TABLE IF NOT EXISTS mp_payments (
      payment_id TEXT PRIMARY KEY,
      user_id INTEGER NOT NULL,
      criado_em TIMESTAMPTZ NOT NULL DEFAULT now())`;
    console.log('[auth] Banco Postgres conectado (tabela users ok).');
  } else {
    console.warn('[auth] DATABASE_URL não definido — MODO DEV em memória (só teste local, dados não persistem).');
  }
  dbReady = true;
  // Admin semeado por variáveis de ambiente (primeira subida)
  const ae = (process.env.ADMIN_EMAIL || '').trim().toLowerCase();
  const ap = process.env.ADMIN_PASSWORD || '';
  if (ae && ap) {
    const existing = await findUserByEmail(ae);
    if (!existing) {
      await createUser({ nome: process.env.ADMIN_NOME || 'Administradora', email: ae, senha_hash: hashPassword(ap), admin: true });
      console.log('[auth] Conta admin criada:', ae);
    } else if (!existing.admin) {
      await setAdmin(existing.id, true);
      console.log('[auth] Conta existente promovida a admin:', ae);
    }
  } else {
    console.warn('[auth] ADMIN_EMAIL/ADMIN_PASSWORD não definidos — nenhuma conta admin semeada.');
  }
}
async function findUserByEmail(email) {
  if (sql) { const r = await sql`SELECT * FROM users WHERE email = ${email}`; return r[0] || null; }
  for (const u of memUsers.values()) if (u.email === email) return u;
  return null;
}
async function findUserById(id) {
  if (sql) { const r = await sql`SELECT * FROM users WHERE id = ${id}`; return r[0] || null; }
  return memUsers.get(Number(id)) || null;
}
async function createUser({ nome, email, senha_hash, admin = false }) {
  if (sql) {
    const r = await sql`INSERT INTO users (nome, email, senha_hash, admin) VALUES (${nome}, ${email}, ${senha_hash}, ${admin}) RETURNING *`;
    return r[0];
  }
  const u = { id: memNextId++, nome, email, senha_hash, status: 'ativo', admin, pro: false, pro_ate: null, mp_ref: null, criado_em: new Date().toISOString() };
  memUsers.set(u.id, u); return u;
}
async function listUsers() {
  if (sql) return sql`SELECT id, nome, email, status, admin, pro, pro_ate, criado_em FROM users ORDER BY criado_em ASC`;
  return [...memUsers.values()].sort((a, b) => a.id - b.id);
}
async function setUserStatus(id, status) {
  if (sql) { const r = await sql`UPDATE users SET status = ${status} WHERE id = ${id} RETURNING id`; return r.length > 0; }
  const u = memUsers.get(Number(id)); if (!u) return false; u.status = status; return true;
}
async function setAdmin(id, admin) {
  if (sql) { await sql`UPDATE users SET admin = ${admin} WHERE id = ${id}`; return; }
  const u = memUsers.get(Number(id)); if (u) u.admin = admin;
}
async function deleteUser(id) {
  if (sql) { const r = await sql`DELETE FROM users WHERE id = ${id} RETURNING id`; return r.length > 0; }
  return memUsers.delete(Number(id));
}
function isProUser(u) {
  if (!u || u.status === 'bloqueado') return false;
  if (u.admin) return true;
  if (!u.pro) return false;
  if (!u.pro_ate) return true;
  return new Date(u.pro_ate).getTime() > Date.now();
}
async function setUserPro(id, proAte, mpRef) {
  if (sql) { await sql`UPDATE users SET pro = ${!!proAte}, pro_ate = ${proAte}, mp_ref = COALESCE(${mpRef || null}, mp_ref) WHERE id = ${id}`; return; }
  const u = memUsers.get(Number(id)); if (u) { u.pro = !!proAte; u.pro_ate = proAte; if (mpRef) u.mp_ref = mpRef; }
}
// Mercado Pago (dormente sem MERCADOPAGO_ACCESS_TOKEN)
const MP_TOKEN = () => (process.env.MERCADOPAGO_ACCESS_TOKEN || '').trim();
const PRO_PRICE = 9.90;
async function mpFetch(pathname, opts = {}) {
  const r = await fetch('https://api.mercadopago.com' + pathname, {
    ...opts,
    headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${MP_TOKEN()}`, ...(opts.headers || {}) },
  });
  let data = {}; try { data = await r.json(); } catch {}
  if (!r.ok) throw new Error(data.message || `Mercado Pago respondeu ${r.status}`);
  return data;
}
// Libera 30 dias de Pro por um pagamento aprovado — IDEMPOTENTE: o mesmo
// paymentId nunca soma duas vezes, venha do webhook, do polling ou dos dois
// ao mesmo tempo (o registro em mp_payments é a trava).
async function claimPayment(paymentId, uid) {
  if (sql) {
    const r = await sql`INSERT INTO mp_payments (payment_id, user_id) VALUES (${String(paymentId)}, ${uid})
      ON CONFLICT (payment_id) DO NOTHING RETURNING payment_id`;
    return r.length > 0;
  }
  const key = String(paymentId);
  if (memProcessedPayments.has(key)) return false;
  memProcessedPayments.add(key);
  return true;
}
async function grantProForApprovedPayment(pay) {
  const uid = Number(pay && pay.external_reference);
  if (!uid || !pay.id || pay.status !== 'approved' || Number(pay.transaction_amount) < PRO_PRICE - 0.01)
    return { granted: false, uid: uid || null };
  if (!(await claimPayment(pay.id, uid))) return { granted: false, duplicate: true, uid };
  const u = await findUserById(uid);
  const base = u && u.pro_ate && new Date(u.pro_ate) > new Date() ? new Date(u.pro_ate) : new Date();
  const proAte = new Date(base.getTime() + 30 * 24 * 3600 * 1000).toISOString();
  await setUserPro(uid, proAte, String(pay.id));
  console.log('[mp] Pro liberado (pagamento aprovado) para usuário', uid);
  return { granted: true, uid, proAte };
}
// Validade do Pix: 30 min, formato ISO com fuso de Brasília (exigência do MP).
function pixExpirationISO(ms = 30 * 60 * 1000) {
  const d = new Date(Date.now() + ms - 3 * 3600 * 1000);
  return d.toISOString().replace(/Z$/, '-03:00');
}
// Pix DIRETO: gera QR/copia-e-cola sem sair da plataforma (API de Pagamentos).
async function createPixPayment(me, base) {
  const partes = String(me.nome || '').trim().split(/\s+/).filter(Boolean);
  const payer = { email: me.email };
  if (partes[0]) payer.first_name = partes[0].slice(0, 50);
  if (partes.length > 1) payer.last_name = partes.slice(1).join(' ').slice(0, 50);
  const expiresAt = pixExpirationISO();
  const pay = await mpFetch('/v1/payments', {
    method: 'POST',
    headers: { 'X-Idempotency-Key': crypto.randomUUID() },
    body: JSON.stringify({
      transaction_amount: PRO_PRICE,
      description: 'InterLive Pro — 1 mês',
      payment_method_id: 'pix',
      payer,
      external_reference: String(me.id),
      notification_url: base + '/api/webhooks/mercadopago',
      date_of_expiration: expiresAt,
    }),
  });
  const td = (pay.point_of_interaction && pay.point_of_interaction.transaction_data) || {};
  if (!pay.id || !td.qr_code) {
    const e = new Error('O Mercado Pago não devolveu o código Pix.');
    e.code = 'pix_unavailable';
    throw e;
  }
  return {
    paymentId: String(pay.id),
    status: pay.status || 'pending',
    qrCode: td.qr_code,
    qrCodeBase64: td.qr_code_base64 || '',
    ticketUrl: td.ticket_url || '',
    expiresAt: pay.date_of_expiration || expiresAt,
    valor: PRO_PRICE,
  };
}
function hashPassword(senha) {
  const salt = crypto.randomBytes(16);
  const hash = crypto.scryptSync(senha, salt, 64);
  return `scrypt$${salt.toString('base64')}$${hash.toString('base64')}`;
}
function verifyPassword(senha, stored) {
  try {
    const [kind, saltB64, hashB64] = String(stored).split('$');
    if (kind !== 'scrypt') return false;
    const expected = Buffer.from(hashB64, 'base64');
    const actual = crypto.scryptSync(senha, Buffer.from(saltB64, 'base64'), expected.length);
    return crypto.timingSafeEqual(actual, expected);
  } catch { return false; }
}
const b64url = buf => Buffer.from(buf).toString('base64url');
function signToken(user) {
  const payload = b64url(JSON.stringify({ sub: user.id, email: user.email, admin: !!user.admin, exp: Date.now() + SESSION_MS }));
  const sig = crypto.createHmac('sha256', SESSION_SECRET).update(payload).digest('base64url');
  return `${payload}.${sig}`;
}
function verifyToken(token) {
  try {
    const [payload, sig] = String(token || '').split('.');
    if (!payload || !sig) return null;
    const expected = crypto.createHmac('sha256', SESSION_SECRET).update(payload).digest('base64url');
    if (sig.length !== expected.length || !crypto.timingSafeEqual(Buffer.from(sig), Buffer.from(expected))) return null;
    const data = JSON.parse(Buffer.from(payload, 'base64url').toString());
    if (!data.exp || data.exp < Date.now()) return null;
    return data;
  } catch { return null; }
}
function tokenFromReq(req) {
  const auth = req.headers.authorization || '';
  if (auth.startsWith('Bearer ')) return auth.slice(7);
  const m = /(?:^|;\s*)interlive_session=([^;]+)/.exec(req.headers.cookie || '');
  return m ? decodeURIComponent(m[1]) : null;
}
async function currentUserFromReq(req) {
  const data = verifyToken(tokenFromReq(req));
  if (!data) return null;
  const user = await findUserById(data.sub);
  if (!user || user.status === 'bloqueado') return null;
  lastSeen.set(user.id, Date.now());
  return user;
}
function publicUser(u) {
  return { id: u.id, nome: u.nome, email: u.email, status: u.status, admin: !!u.admin,
    pro: isProUser(u),
    pro_ate: u.pro_ate instanceof Date ? u.pro_ate.toISOString() : (u.pro_ate || null),
    criado_em: u.criado_em instanceof Date ? u.criado_em.toISOString() : u.criado_em };
}
function sendJSON(res, code, obj, extraHeaders = {}) {
  res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store', ...extraHeaders });
  res.end(JSON.stringify(obj));
}
function sessionCookie(req, token) {
  const secure = req.headers['x-forwarded-proto'] === 'https' || process.env.NODE_ENV === 'production';
  return `interlive_session=${encodeURIComponent(token)}; HttpOnly; Path=/; SameSite=Lax; Max-Age=${SESSION_MS / 1000}${secure ? '; Secure' : ''}`;
}
function readJSONBody(req) {
  return new Promise((resolve, reject) => {
    let size = 0; const chunks = [];
    req.on('data', c => { size += c.length; if (size > 16384) { reject(new Error('body grande')); req.destroy(); } else chunks.push(c); });
    req.on('end', () => { try { resolve(chunks.length ? JSON.parse(Buffer.concat(chunks).toString()) : {}); } catch { reject(new Error('json inválido')); } });
    req.on('error', reject);
  });
}
const EMAIL_RE = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;
async function handleAuthAPI(req, res, pathname) {
  if (!dbReady) return sendJSON(res, 503, { error: 'Servidor ainda iniciando, tenta de novo em instantes.' });
  try {
    if (req.method === 'POST' && pathname === '/api/register') {
      const { nome, email, senha } = await readJSONBody(req);
      const nomeLimpo = String(nome || '').trim().slice(0, 80);
      const emailLimpo = String(email || '').trim().toLowerCase().slice(0, 160);
      if (nomeLimpo.length < 2) return sendJSON(res, 400, { error: 'Digita seu nome.' });
      if (!EMAIL_RE.test(emailLimpo)) return sendJSON(res, 400, { error: 'Digita um e-mail válido, ex.: voce@email.com' });
      if (typeof senha !== 'string' || senha.length < 6) return sendJSON(res, 400, { error: 'A senha do InterLive precisa ter pelo menos 6 caracteres.' });
      if (await findUserByEmail(emailLimpo)) return sendJSON(res, 409, { error: 'Esse e-mail já tem conta. Toca em Entrar.' });
      let user;
      try { user = await createUser({ nome: nomeLimpo, email: emailLimpo, senha_hash: hashPassword(senha) }); }
      catch (e) { if (String(e.message).includes('unique') || e.code === '23505') return sendJSON(res, 409, { error: 'Esse e-mail já tem conta. Toca em Entrar.' }); throw e; }
      lastSeen.set(user.id, Date.now());
      return sendJSON(res, 201, { user: publicUser(user) }, { 'Set-Cookie': sessionCookie(req, signToken(user)) });
    }
    if (req.method === 'POST' && pathname === '/api/login') {
      const { email, senha } = await readJSONBody(req);
      const emailLimpo = String(email || '').trim().toLowerCase();
      const user = EMAIL_RE.test(emailLimpo) ? await findUserByEmail(emailLimpo) : null;
      if (!user || typeof senha !== 'string' || !verifyPassword(senha, user.senha_hash))
        return sendJSON(res, 401, { error: 'E-mail ou senha incorretos. Confere e tenta de novo.' });
      if (user.status === 'bloqueado')
        return sendJSON(res, 403, { error: 'Sua conta está bloqueada. Fala com a administradora do InterLive.' });
      lastSeen.set(user.id, Date.now());
      return sendJSON(res, 200, { user: publicUser(user) }, { 'Set-Cookie': sessionCookie(req, signToken(user)) });
    }
    if (req.method === 'POST' && pathname === '/api/logout') {
      const data = verifyToken(tokenFromReq(req));
      if (data) { lastSeen.delete(data.sub); const s = sessions.get(data.sub); if (s) disconnectSession(s); }
      return sendJSON(res, 200, { ok: true }, { 'Set-Cookie': 'interlive_session=; HttpOnly; Path=/; SameSite=Lax; Max-Age=0' });
    }
    if (req.method === 'GET' && pathname === '/api/me') {
      const user = await currentUserFromReq(req);
      if (!user) return sendJSON(res, 401, { error: 'Não logado.' });
      return sendJSON(res, 200, { user: publicUser(user) });
    }
    if (req.method === 'GET' && pathname === '/api/plan') {
      return sendJSON(res, 200, { preco: PRO_PRICE, pagamentoAtivo: !!MP_TOKEN() });
    }
    if (pathname === '/api/trial/status' || pathname === '/api/trial/start') {
      return sendJSON(res, 410, { error: 'O teste de 2 minutos acabou. Assine o InterLive Pro para liberar todos os jogos. 👑', code: 'trial_removed' });
    }
    if (req.method === 'POST' && pathname === '/api/access') {
      const { game } = await readJSONBody(req);
      const me = await currentUserFromReq(req);
      if (isProUser(me)) return sendJSON(res, 200, { ok: true });
      return sendJSON(res, 403, { error: 'Este jogo é do InterLive Pro. Assine por R$ 9,90/mês para liberar todos os jogos. 👑', code: 'pro_required' });
    }
    if (req.method === 'POST' && pathname === '/api/checkout') {
      const me = await currentUserFromReq(req);
      if (!me) return sendJSON(res, 401, { error: 'Cria sua conta ou entra para assinar.' });
      if (isProUser(me)) return sendJSON(res, 400, { error: 'Você já tem o Pro ativo! 👑' });
      if (!MP_TOKEN()) return sendJSON(res, 503, { error: 'O pagamento online ainda está em ativação. Nenhum valor foi cobrado.', code: 'payment_not_configured' });
      const { metodo } = await readJSONBody(req);
      const base = (process.env.PUBLIC_URL || `https://${req.headers.host}`).replace(/\/$/, '');
      try {
        if (metodo === 'Pix') {
          // Pix DIRETO na plataforma: QR/copia-e-cola aqui mesmo, sem redirect.
          // Webhook e/ou polling liberam 30 dias (idempotente).
          try {
            const pix = await createPixPayment(me, base);
            return sendJSON(res, 200, { metodo: 'Pix', pix });
          } catch (e) {
            console.error('[mp] Pix direto falhou:', e.message);
            return sendJSON(res, 502, {
              error: 'Não consegui gerar o Pix aqui na plataforma agora. Você pode pagar o Pix pela tela do Mercado Pago, sem perder sua conta.',
              code: 'pix_direct_failed', fallback: 'PixPro',
            });
          }
        }
        if (metodo === 'PixPro') {
          // Alternativa antiga: Pix pela tela do Mercado Pago (Checkout Pro).
          const pref = await mpFetch('/checkout/preferences', { method: 'POST', body: JSON.stringify({
            items: [{ title: 'InterLive Pro — 1 mês', quantity: 1, unit_price: PRO_PRICE, currency_id: 'BRL' }],
            payer: { email: me.email },
            external_reference: String(me.id),
            back_urls: { success: base + '/', pending: base + '/', failure: base + '/' },
            notification_url: base + '/api/webhooks/mercadopago',
          }) });
          return sendJSON(res, 200, { init_point: pref.init_point });
        }
        // Cartão: assinatura mensal que renova sozinha.
        const pre = await mpFetch('/preapproval', { method: 'POST', body: JSON.stringify({
          reason: 'InterLive Pro',
          auto_recurring: { frequency: 1, frequency_type: 'months', transaction_amount: PRO_PRICE, currency_id: 'BRL' },
          payer_email: me.email,
          back_url: base + '/',
          external_reference: String(me.id),
          status: 'pending',
        }) });
        await setUserPro(me.id, me.pro_ate || null, pre.id).catch(() => {});
        return sendJSON(res, 200, { init_point: pre.init_point });
      } catch (e) {
        console.error('[mp] checkout falhou:', e.message);
        return sendJSON(res, 502, { error: 'Não consegui iniciar o pagamento no Mercado Pago. Tenta de novo em instantes.' });
      }
    }
    const pixStatusMatch = /^\/api\/checkout\/pix\/(\d+)$/.exec(pathname);
    if (req.method === 'GET' && pixStatusMatch) {
      const me = await currentUserFromReq(req);
      if (!me) return sendJSON(res, 401, { error: 'Não logado.' });
      if (!MP_TOKEN()) return sendJSON(res, 503, { error: 'O pagamento online ainda está em ativação.', code: 'payment_not_configured' });
      try {
        const pay = await mpFetch('/v1/payments/' + encodeURIComponent(pixStatusMatch[1]));
        if (Number(pay.external_reference) !== Number(me.id))
          return sendJSON(res, 404, { error: 'Pagamento não encontrado.' });
        if (pay.status === 'approved') await grantProForApprovedPayment(pay);
        const fresh = await findUserById(me.id);
        return sendJSON(res, 200, {
          status: pay.status || 'pending',
          pro: isProUser(fresh),
          proAte: fresh && fresh.pro_ate ? new Date(fresh.pro_ate).toISOString() : null,
          user: fresh ? publicUser(fresh) : null,
        });
      } catch (e) {
        console.error('[mp] status Pix falhou:', e.message);
        return sendJSON(res, 502, { error: 'Não consegui conferir o pagamento agora. Tenta de novo em instantes.' });
      }
    }
    if (req.method === 'POST' && pathname === '/api/webhooks/mercadopago') {
      // Dormente sem token: confirma o recebimento e não mexe em nada.
      if (!MP_TOKEN()) return sendJSON(res, 200, { ok: true, ignored: true });
      const body = await readJSONBody(req).catch(() => ({}));
      const url = new URL(req.url, 'http://x');
      const type = body.type || url.searchParams.get('type') || '';
      const dataId = (body.data && body.data.id) || url.searchParams.get('data.id') || '';
      // Assinatura do webhook (se o segredo estiver configurado)
      const secret = (process.env.MERCADOPAGO_WEBHOOK_SECRET || '').trim();
      if (secret) {
        const sig = String(req.headers['x-signature'] || '');
        const ts = (/(?:^|,)ts=([^,]+)/.exec(sig) || [])[1] || '';
        const v1 = (/(?:^|,)v1=([^,]+)/.exec(sig) || [])[1] || '';
        const manifest = `id:${String(dataId).toLowerCase()};request-id:${req.headers['x-request-id'] || ''};ts:${ts};`;
        const expected = crypto.createHmac('sha256', secret).update(manifest).digest('hex');
        if (!v1 || v1.length !== expected.length || !crypto.timingSafeEqual(Buffer.from(v1), Buffer.from(expected)))
          return sendJSON(res, 401, { error: 'assinatura inválida' });
      }
      try {
        // Nunca confiar só no aviso: busca o recurso no Mercado Pago.
        if (type === 'payment' && dataId) {
          const pay = await mpFetch('/v1/payments/' + encodeURIComponent(dataId));
          await grantProForApprovedPayment(pay); // idempotente (mp_payments)
        } else if ((type === 'subscription_preapproval' || type === 'preapproval') && dataId) {
          const pre = await mpFetch('/preapproval/' + encodeURIComponent(dataId));
          const uid = Number(pre.external_reference);
          if (uid && pre.status === 'authorized') {
            await setUserPro(uid, new Date(Date.now() + 35 * 24 * 3600 * 1000).toISOString(), pre.id);
            console.log('[mp] Pro liberado (assinatura cartão) para usuário', uid);
          } else if (uid && (pre.status === 'cancelled' || pre.status === 'paused')) {
            await setUserPro(uid, null, pre.id);
            console.log('[mp] Pro removido (assinatura', pre.status + ') usuário', uid);
          }
        }
      } catch (e) { console.error('[mp] webhook:', e.message); }
      return sendJSON(res, 200, { ok: true });
    }
    // ===== Admin =====
    if (pathname.startsWith('/api/admin/')) {
      const me = await currentUserFromReq(req);
      if (!me) return sendJSON(res, 401, { error: 'Não logado.' });
      if (!me.admin) return sendJSON(res, 403, { error: 'Só a administradora pode acessar.' });
      if (req.method === 'GET' && pathname === '/api/admin/users') {
        const users = (await listUsers()).map(u => ({ ...publicUser(u),
          online: u.status === 'ativo' && (Date.now() - (lastSeen.get(u.id) || 0) < 5 * 60 * 1000) }));
        return sendJSON(res, 200, { users });
      }
      const m = /^\/api\/admin\/users\/(\d+)\/(block|unblock)$/.exec(pathname);
      if (req.method === 'POST' && m) {
        const target = await findUserById(Number(m[1]));
        if (!target) return sendJSON(res, 404, { error: 'Usuário não encontrado.' });
        if (target.admin) return sendJSON(res, 400, { error: 'A conta administradora não pode ser bloqueada.' });
        await setUserStatus(target.id, m[2] === 'block' ? 'bloqueado' : 'ativo');
        if (m[2] === 'block') { lastSeen.delete(target.id); const s = sessions.get(target.id); if (s) { disconnectSession(s, 'Sua conta foi bloqueada.'); for (const ws of [...s.clients]) { try { ws.close(4403, 'bloqueado'); } catch {} } } }
        return sendJSON(res, 200, { ok: true });
      }
      const pr = /^\/api\/admin\/users\/(\d+)\/pro$/.exec(pathname);
      if (pr && (req.method === 'POST' || req.method === 'DELETE')) {
        const target = await findUserById(Number(pr[1]));
        if (!target) return sendJSON(res, 404, { error: 'Usuário não encontrado.' });
        if (target.admin) return sendJSON(res, 400, { error: 'A administradora já tem tudo liberado. 👑' });
        if (req.method === 'DELETE') { await setUserPro(target.id, null); const s = sessions.get(target.id); if (s) disconnectSession(s, 'Seu Pro terminou.'); return sendJSON(res, 200, { ok: true }); }
        const { dias } = await readJSONBody(req).catch(() => ({}));
        const d = Math.min(366, Math.max(1, Number(dias) || 30));
        await setUserPro(target.id, new Date(Date.now() + d * 24 * 3600 * 1000).toISOString());
        return sendJSON(res, 200, { ok: true, dias: d });
      }
      const d = /^\/api\/admin\/users\/(\d+)$/.exec(pathname);
      if (req.method === 'DELETE' && d) {
        const target = await findUserById(Number(d[1]));
        if (!target) return sendJSON(res, 404, { error: 'Usuário não encontrado.' });
        if (target.admin) return sendJSON(res, 400, { error: 'A conta administradora não pode ser apagada.' });
        await deleteUser(target.id); lastSeen.delete(target.id); const s = sessions.get(target.id); if (s) { disconnectSession(s); for (const ws of [...s.clients]) { try { ws.close(4403, 'conta apagada'); } catch {} } sessions.delete(target.id); }
        return sendJSON(res, 200, { ok: true });
      }
      return sendJSON(res, 404, { error: 'Rota admin não encontrada.' });
    }
    return sendJSON(res, 404, { error: 'Rota não encontrada.' });
  } catch (e) {
    console.error('[auth] erro:', e.message);
    return sendJSON(res, 500, { error: 'Erro no servidor. Tenta de novo.' });
  }
}

const server = http.createServer(async (req, res) => {
  const pathname0 = new URL(req.url, 'http://x').pathname;
  if (pathname0 === '/healthz') { sendJSON(res, 200, { ok: true, lives: activeLiveCount(), maxLives: MAX_LIVES }); return; }
  if (pathname0.startsWith('/api/')) { handleAuthAPI(req, res, pathname0); return; }
  if (req.url.startsWith('/tts') || req.url.startsWith('/connect') || req.url.startsWith('/disconnect')) {
    // Conectar no TikTok e voz (/tts): só Pro/admin, sem exceção pública.
    const me = dbReady ? await currentUserFromReq(req).catch(() => null) : null;
    if (!isProUser(me)) {
      sendJSON(res, 403, { error: 'Este jogo é do InterLive Pro. Assine por R$ 9,90/mês para liberar todos os jogos. 👑', code: 'pro_required' }); return;
    }
  }
  if (req.url.startsWith('/tts')) { handleTTS(req, res); return; }
  if (req.url.startsWith('/connect') || req.url.startsWith('/disconnect')) {
    const me = await currentUserFromReq(req).catch(() => null);
    if (!isProUser(me)) { sendJSON(res, 403, { error: 'Este jogo é do InterLive Pro. 👑', code: 'pro_required' }); return; }
    if (req.url.startsWith('/disconnect')) {
      const s = sessions.get(me.id);
      if (s) await disconnectSession(s, 'Desconectado da live.');
      sendJSON(res, 200, { ok: true }); return;
    }
    const u = new URL(req.url, 'http://x').searchParams.get('user') || '';
    const r = await connectTikTok(me.id, u);
    sendJSON(res, r.ok ? 200 : (r.status || 502), r);
    return;
  }
  const pathname = new URL(req.url, 'http://x').pathname;
  const file = pathname === '/' ? 'index.html' : pathname.slice(1);
  const fp = path.join(__dirname, 'public', file);
  const TYPES = { '.html': 'text/html; charset=utf-8', '.webmanifest': 'application/manifest+json; charset=utf-8',
    '.js': 'text/javascript; charset=utf-8', '.png': 'image/png', '.json': 'application/json; charset=utf-8',
    '.txt': 'text/plain; charset=utf-8', '.xml': 'application/xml; charset=utf-8' };
  if (fp.startsWith(path.join(__dirname, 'public')) && fs.existsSync(fp) && fs.statSync(fp).isFile()) {
    // Página, SW e manifest nunca ficam em cache (senão o iPhone abre versão velha);
    // ícones podem cachear.
    const noCache = file === 'index.html' || file === 'sw.js' || file.endsWith('.webmanifest') || file.endsWith('.html');
    res.writeHead(200, {'Content-Type': TYPES[path.extname(file)] || 'application/octet-stream',
      'Cache-Control': noCache ? 'no-cache, no-store, must-revalidate' : 'public, max-age=86400',
      ...(noCache ? { 'Pragma': 'no-cache', 'Expires': '0' } : {})});
    res.end(fs.readFileSync(fp));
  } else { res.writeHead(404); res.end('404'); }
});

const wss = new WebSocketServer({ server, verifyClient: async (info, cb) => {
  try {
    const u = dbReady ? await currentUserFromReq(info.req) : null;
    if (!isProUser(u)) return cb(false, 403, 'pro necessario');
    info.req.interliveUserId = u.id;
    cb(true);
  } catch { cb(false, 403, 'pro necessario'); }
} });
wss.on('connection', (ws, req) => {
  const s = getSession(req.interliveUserId);
  if (s.cleanupTimer) { clearTimeout(s.cleanupTimer); s.cleanupTimer = null; }
  s.clients.add(ws);
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  ws.on('close', () => {
    s.clients.delete(ws);
    if (s.clients.size === 0) scheduleNoClientCleanup(s);
  });
  ws.on('error', () => { try { ws.terminate(); } catch {} });
  ws.send(JSON.stringify({ type: 'status', text: s.tiktokUser && (s.connection || s.connecting)
    ? `Ouvindo @${s.tiktokUser}` : 'Digite seu @ e toque em Conectar' }));
});
// Ping/pong: derruba tela morta para não segurar vaga de live.
const wsHeartbeat = setInterval(() => {
  for (const s of sessions.values()) for (const ws of [...s.clients]) {
    if (ws.isAlive === false) { try { ws.terminate(); } catch {} s.clients.delete(ws); continue; }
    ws.isAlive = false;
    try { ws.ping(); } catch {}
  }
}, 30000);
if (wsHeartbeat.unref) wsHeartbeat.unref();

initDB().catch(e => console.error('[auth] Falha ao iniciar banco:', e.message))
  .finally(() => server.listen(PORT, () => console.log(`InterLive em http://localhost:${PORT} (máx. ${MAX_LIVES} lives simultâneas)`)));
