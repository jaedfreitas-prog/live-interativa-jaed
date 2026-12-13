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

const server = http.createServer((req, res) => {
  if (req.url.startsWith('/tts')) { handleTTS(req, res); return; }
  if (req.url.startsWith('/connect')) {
    const u = new URL(req.url, 'http://x').searchParams.get('user') || '';
    connectTikTok(u).then(r => { res.writeHead(200, {'Content-Type':'application/json'}); res.end(JSON.stringify(r)); });
    return;
  }
  const pathname = new URL(req.url, 'http://x').pathname;
  const file = pathname === '/' ? 'index.html' : pathname.slice(1);
  const fp = path.join(__dirname, 'public', file);
  const TYPES = { '.html': 'text/html; charset=utf-8', '.webmanifest': 'application/manifest+json; charset=utf-8',
    '.js': 'text/javascript; charset=utf-8', '.png': 'image/png', '.json': 'application/json; charset=utf-8' };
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

const wss = new WebSocketServer({ server });
wss.on('connection', ws => { clients.add(ws); ws.on('close', () => clients.delete(ws));
  ws.send(JSON.stringify({ type: 'status', text: currentUser ? `Ouvindo @${currentUser}` : 'Digite seu @ e toque em Conectar' })); });

server.listen(PORT, () => console.log(`Live Interativa da Jaed em http://localhost:${PORT}`));
