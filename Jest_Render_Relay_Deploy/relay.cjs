'use strict';
// Public rendezvous/relay service. Routes only bounded per-seat messages in memory,
// not authoritative game state, full decks, host private hands, saves, or admin credentials.
// Deploy over HTTPS/WSS on a single instance (rooms are held in memory).
const http=require('node:http');
const fs=require('node:fs');
const path=require('node:path');
const crypto=require('node:crypto');
const {acceptWebSocket}=require('./ws-lite.cjs');
const PORT=Number(process.env.PORT||4180);
// Render must listen on 0.0.0.0; local runs remain loopback-only by default.
const HOST=process.env.HOST||(process.env.RENDER?'0.0.0.0':'127.0.0.1');
const rooms=new Map(),visitors=new Map(),retiredCodes=new Map();
const ALPHABET='ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
const MAX_ROOMS=100,ROOM_IDLE_LIFETIME=6*3600*1000;
const MAX_HOST_PAYLOAD_BYTES=49152;
// A brief host network outage must not destroy a live match. The host game
// remains in its existing local process; no private state goes to the relay.
const HOST_GRACE_MS=Number.isFinite(Number(process.env.JEST_HOST_GRACE_MS))
 ? Math.max(1000,Math.min(180000,Number(process.env.JEST_HOST_GRACE_MS))) : 120000;
function destroyRoom(room,reason='hostLeft'){
 if(rooms.get(room.code)!==room)return;
 rooms.delete(room.code);for(const old of room.retiredCodes||[])retiredCodes.delete(old);clearTimeout(room.hostExpiryTimer);room.hostExpiryTimer=null;
 clearTimeout(room.unjoinedExpiryTimer);room.unjoinedExpiryTimer=null;
 if(room.host){room.host.room=null;room.host.role=null}
 if(room.guest){room.guest.send({type:reason});room.guest.room=null;room.guest.role=null}
 for(const s of room.spectators.values()){s.send({type:reason});s.room=null;s.role=null;}room.spectators.clear();
 room.host=null;room.guest=null;room.guestTicket=null;room.hostTicket=null;
}

function code(){let s;do{s=Array.from(crypto.randomBytes(6),b=>ALPHABET[b%ALPHABET.length]).join('')}while(rooms.has(s)||retiredCodes.has(s));return s}
function recent(ip){let t=visitors.get(ip);const now=Date.now();if(!t||now>t.reset){t={count:0,reset:now+60000};visitors.set(ip,t)}return ++t.count<=30}
function allowsMessage(client){
 const now=Date.now();
 if(!client.rate||now>=client.rate.until)client.rate={until:now+10000,count:0};
 return ++client.rate.count<=400; // generous limit even for rapid state updates
}
function leave(client,details={}){
 if(!client.room)return;
 const reasonCode=typeof details.reasonCode==='string'&&/^REL-[A-Z][0-9]{3}$/.test(details.reasonCode)?details.reasonCode:(client.explicitLeave?'REL-C200':'REL-C100');
 const closeCode=Number.isInteger(details.closeCode)&&details.closeCode>=1000&&details.closeCode<=4999?details.closeCode:null;
 const frameBytes=Number.isSafeInteger(details.frameBytes)&&details.frameBytes>=0?details.frameBytes:null;
 // No room identifiers, session tokens, user names or private match state in logs.
 console.log(JSON.stringify({event:'relay_disconnect',role:client.role==='host'?'host':'guest',reasonCode,closeCode,...(frameBytes!==null?{frameBytes}:{})}));
 const room=client.room;client.room=null;
 if(client.role==='spectator'){room.spectators.delete(client.spectatorId);room.host?.send({type:'spectatorRoster',spectators:[...room.spectators.keys()]});}
 else if(client.role==='host'){
  if(client.explicitLeave)destroyRoom(room);
  else if(room.host===client){
   room.host=null;room.hostResumeUntil=Date.now()+HOST_GRACE_MS;
   for(const s of room.spectators.values())s.send({type:"spectatorHostAway"});
   // A guest with an open socket also must stop submitting decisions.
   room.guest?.send({type:'hostDisconnected',reconnectSeconds:Math.ceil(HOST_GRACE_MS/1000),reasonCode,closeCode});
   clearTimeout(room.hostExpiryTimer);
   room.hostExpiryTimer=setTimeout(()=>{
    if(room.host===null&&rooms.get(room.code)===room)destroyRoom(room,'hostLeft');
   },HOST_GRACE_MS);
   room.hostExpiryTimer.unref?.();
  }
 }else if(client.role==='guest'&&room.guest===client){
  room.guest=null;
  if(client.explicitLeave){room.guestTicket=null;room.guestName=null}
  room.guestReady=false;
  room.host?.send({type:'guestLeft',reasonCode,closeCode});
 }
 client.role=null;
}
const validGameVersion=v=>typeof v==='string'&&/^\d{1,4}\.\d{1,3}\.\d{1,3}$/.test(v);
const wrongVersion=room=>`Wrong Game Version (Host: ${room.gameVersion})`;
// Keep the temporary live mixed-version policy. Opt in to strict checking when desired.
const enforceVersion=process.env.JEST_ENFORCE_GAME_VERSION==='1';
const versionFields=(room,message)=>({hostVersion:enforceVersion?room.gameVersion:(validGameVersion(message.gameVersion)?message.gameVersion:null),actualHostVersion:room.gameVersion,versionEnforcement:enforceVersion,roomCodeRefresh:true,spectatorsSupported:true});
function handle(client,message){
 if(!message||typeof message!=='object'||Array.isArray(message))return client.send({type:'error',error:'Invalid message'});
 const type=message.type;
 if(type==='create'){
  if(!recent(client.ip))return client.send({type:'error',error:'Too many room requests. Try again later.'});
  if(client.room)return client.send({type:'error',error:'Leave your existing room first'});
  if(rooms.size>=MAX_ROOMS)return client.send({type:'error',error:'Lobby service is full'});
  if(enforceVersion&&!validGameVersion(message.gameVersion))return client.send({type:'error',error:'Update Jest to create a room with version checking.'});
  const room={code:code(),host:client,gameVersion:validGameVersion(message.gameVersion)?message.gameVersion:null,retiredCodes:new Set(),hostTicket:crypto.randomBytes(32).toString('hex'),
   hostResumeUntil:0,hostExpiryTimer:null,guest:null,guestTicket:null,guestName:null,guestReady:false,
   spectators:new Map(),allowSpectators:true,spectatorSupport:false,guestEverJoined:false,unjoinedExpiryTimer:null,created:Date.now(),lastActivity:Date.now()};rooms.set(room.code,room);
  // Only rooms that have NEVER been joined expire after five minutes.
  // An actual setTimeout avoids a possible 60-second cleanup lag.
  room.unjoinedExpiryTimer=setTimeout(()=>{
   if(rooms.get(room.code)!==room||room.guestEverJoined)return;
   room.host?.send({type:'expired',reason:'no_guest',message:'Room expired — nobody joined within 5 minutes.'});
   destroyRoom(room,'expired');
  },300000);
  room.unjoinedExpiryTimer.unref?.();
  client.role='host';client.room=room;client.explicitLeave=false;
  return client.send({type:'created',code:room.code,...versionFields(room,message),hostReconnectToken:room.hostTicket,expiresAt:room.created+300000});
 }
 if(type==='resumeHost'){
  if(client.room)return client.send({type:'error',error:'Leave your existing room first'});
  if(!recent(client.ip))return client.send({type:'error',error:'Too many room requests. Try again later.'});
  const requestedCode=String(message.code||'').trim().toUpperCase();
  const room=rooms.get(requestedCode)||retiredCodes.get(requestedCode);
  const provided=typeof message.hostReconnectToken==='string'?message.hostReconnectToken:'';
  if(!room||room.host||Date.now()>room.hostResumeUntil||
     !/^[a-f0-9]{64}$/.test(provided)||
     !crypto.timingSafeEqual(Buffer.from(room.hostTicket,'hex'),Buffer.from(provided,'hex')))
    return client.send({type:'error',error:'Host seat unavailable or reconnect token invalid'});
  if(enforceVersion&&message.gameVersion!==room.gameVersion)return client.send({type:'error',error:wrongVersion(room)});
  room.host=client;room.hostResumeUntil=0;clearTimeout(room.hostExpiryTimer);room.hostExpiryTimer=null;
  room.lastActivity=Date.now();client.role='host';client.room=room;client.explicitLeave=false;
  client.send({type:'hostResumed',code:room.code,...versionFields(room,message),guestConnected:!!room.guest,
    guestName:room.guestName,guestReady:room.guestReady===true,spectators:[...room.spectators.keys()],allowSpectators:room.allowSpectators,spectatorSupport:room.spectatorSupport});
  room.guest?.send({type:'hostResumed'});for(const s of room.spectators.values())s.send({type:"spectatorHostResumed"});
  return;
 }
 if(type==='spectate'){
  const room=rooms.get(String(message.code||'').trim().toUpperCase());
  if(client.room||!recent(client.ip)||!room?.host||!room.allowSpectators||room.spectators.size>=2)return client.send({type:'error',error:'Spectator seat unavailable'});
  if(enforceVersion&&message.gameVersion!==room.gameVersion)return client.send({type:'error',error:wrongVersion(room)});
  client.role='spectator';client.room=room;client.spectatorId=crypto.randomBytes(8).toString('hex');room.spectators.set(client.spectatorId,client);
  client.send({type:'spectatorJoined',code:room.code,id:client.spectatorId,support:room.spectatorSupport});
  room.host.send({type:'spectatorRoster',spectators:[...room.spectators.keys()]});return;
 }
 if(type==='join'){
  if(client.room)return client.send({type:'error',error:'Already in a room'});
  if(!recent(client.ip))return client.send({type:'error',error:'Too many attempts. Try again later.'});
  const room=rooms.get(String(message.code||'').trim().toUpperCase());
  if(!room)return client.send({type:'error',error:'Room not found'});
  if(enforceVersion&&message.gameVersion!==room.gameVersion)return client.send({type:'error',error:wrongVersion(room)});
  if(!room.host)return client.send({type:'error',error:'Host temporarily disconnected; try again shortly'});
  const provided=typeof message.reconnectToken==='string'?message.reconnectToken:'';
  if(room.guestTicket){
   const expected=Buffer.from(room.guestTicket,'hex');
   if(!/^[a-f0-9]{64}$/.test(provided)||
       !crypto.timingSafeEqual(expected,Buffer.from(provided,'hex')))
    return client.send({type:'error',error:'Rival seat reserved for the original player; reconnect using that session.'});
  }
  if(room.guest){
   // A legitimate original guest may reconnect before the old WebSocket's
   // close event reaches the relay. Authenticated ticket takes precedence.
   if(room.guestTicket&&/^[a-f0-9]{64}$/.test(provided)){
    const old=room.guest;old.send({type:'sessionReplaced'});
    old.room=null;old.role=null;old.ws?.close?.();room.guest=null;
   }else return client.send({type:'error',error:'Room is already full'});
  }
  if(!room.guestTicket)room.guestTicket=crypto.randomBytes(32).toString('hex');
  client.role='guest';client.room=room;room.guest=client;client.explicitLeave=false;
  room.guestEverJoined=true;clearTimeout(room.unjoinedExpiryTimer);room.unjoinedExpiryTimer=null;
  const name=room.guestName||String(message.name||'Rival').slice(0,30).replace(/[<>\x00-\x1f]/g,'')||'Rival';
  room.guestName=name;
  room.guestReady=false;room.host.send({type:'guestJoined',name,guestVersion:validGameVersion(message.gameVersion)?message.gameVersion:null});
  return client.send({type:'joined',code:room.code,...versionFields(room,message),name,reconnectToken:room.guestTicket});
 }
 if(type==='refreshRoomCode'){
  const reject=error=>client.send({type:'roomCodeRefreshRejected',error});
  const room=client.room;
  if(client.role!=='host'||!room||room.host!==client)return reject('Only the host can refresh the room code.');
  if(room.guestEverJoined||room.guest||room.guestTicket)return reject('Room code can only be refreshed before your Rival first joins.');
  if(Date.now()>=room.created+300000)return reject('Room has expired.');
  if(!recent(client.ip))return reject('Too many room requests. Try again later.');
  // Keep the same room object, creation time, expiry timer and reconnect token.
  const old=room.code,next=code();rooms.delete(old);room.retiredCodes.add(old);retiredCodes.set(old,room);
  room.code=next;rooms.set(next,room);
  return client.send({type:'roomCodeRefreshed',code:next,expiresAt:room.created+300000});
 }
 if(type==='leave'){
  client.explicitLeave=true;leave(client);return client.send({type:'left'});
 }
 if(!client.room)return client.send({type:'error',error:'Join a room first'});
 const room=client.room;
 if(client.role==='spectator'){
  if(type==='spectatorPing'&&room.spectatorSupport&&room.host&&[0,1].includes(message.seat)&&Number.isFinite(message.x)&&Number.isFinite(message.y)&&message.x>=0&&message.x<=1&&message.y>=0&&message.y<=1&&Date.now()-(client.lastPing||0)>=2000){client.lastPing=Date.now();const dest=message.seat===0?room.host:room.guest;dest?.send({type:'spectatorPing',x:message.x,y:message.y,id:crypto.randomBytes(8).toString('hex')});return;}
  return client.send({type:'error',error:'Spectators are read-only; ping disabled or cooling down'});
 }
 if(client.role==='host'&&type==='spectatorRules'){
  room.allowSpectators=message.allow===true;room.spectatorSupport=message.support===true;
  if(!room.allowSpectators){for(const s of room.spectators.values()){s.send({type:'spectatorRemoved'});s.room=null;s.role=null;}room.spectators.clear();}
  for(const s of room.spectators.values())s.send({type:'spectatorRules',support:room.spectatorSupport});
  return client.send({type:'spectatorRoster',spectators:[...room.spectators.keys()]});
 }
 if(client.role==='host'&&type==='removeSpectator'){
  const s=room.spectators.get(message.id);if(s){s.send({type:'spectatorRemoved'});s.room=null;s.role=null;room.spectators.delete(message.id);}
  return client.send({type:'spectatorRoster',spectators:[...room.spectators.keys()]});
 }
 if(client.role==='host'&&type==='spectatorState'){
  if(!allowsMessage(client)||typeof message.data!=='string'||message.data.length>45000||![0,1].includes(message.seat))return;
  for(const s of room.spectators.values())s.send({type:'spectatorState',seat:message.seat,data:message.data});return;
 }
 client.room.lastActivity=Date.now();
 if(['toGuest','toHost'].includes(type)&&!allowsMessage(client))return client.send({type:'error',error:'Too many match messages'});
 if(client.role==='guest'&&type==='ready'){
  const ready=message.ready===true;client.room.guestReady=ready;client.room.host?.send({type:'guestReady',ready});return client.send({type:'readySet',ready});
 }
 if(client.role==='host'&&type==='toGuest'){
  // Relay opaque, bounded gameplay payloads, never authoritative match data.
  // Only the host can send guest views; the relay does not store them.
  if(!client.room.guest)return client.send({type:'error',error:'No guest connected'});
  if(!message.payload||typeof message.payload!=='object'||Array.isArray(message.payload))return client.send({type:'error',error:'Invalid payload'});
  if(Buffer.byteLength(JSON.stringify(message.payload),'utf8')>MAX_HOST_PAYLOAD_BYTES)return client.send({type:'error',error:'Payload too large'});
  return client.room.guest.send({type:'hostMessage',payload:message.payload});
 }
 if(client.role==='guest'&&type==='toHost'){
  // The room association, not any client-provided player ID, identifies seat 1.
  // Host must still validate decision ID, action shape and whose turn it is.
  const payload=message.payload;
  if(!payload||typeof payload!=='object'||Array.isArray(payload)||
     !['matchAction','requestState','diceSkin'].includes(payload.kind)||
     Buffer.byteLength(JSON.stringify(payload),'utf8')>1000)
    return client.send({type:'error',error:'Invalid game message'});
  if(!client.room.host)return client.send({type:'hostDisconnected',reconnectSeconds:Math.ceil(HOST_GRACE_MS/1000)});
  return client.room.host.send({type:'guestMessage',payload});
 }
 // A real, active host sends periodic application keepalives over WSS.
 // Render counts inbound WebSocket traffic as activity on its free tier.
 if(client.role==='host'&&type==='ping')return client.send({type:'pong'});
 client.send({type:'error',error:'Unknown lobby message'});
}
const server=http.createServer((req,res)=>{
 const uri=new URL(req.url,'http://localhost');
 if(req.method!=='GET'){res.writeHead(405);return res.end()}
 if(uri.pathname==='/health'||uri.pathname==='/status'){
  const health={ok:true,service:'jest-room-relay',relayRevision:'p1-p3-ws-fragments-v0.28.6-r3-size',releaseVersion:'0.29.05',gameVersionCheck:enforceVersion,versionEnforcement:enforceVersion,versionCompatibility:!enforceVersion,roomCodeRefresh:true,spectatorsSupported:true,maxFrameBytes:65536,maxMessageBytes:65536,maxHostPayloadBytes:49152};
  const accept=String(req.headers.accept||'').toLowerCase();
  const browser=accept.split(',').some(v=>v.trim().split(';')[0]==='text/html'&&!/;\s*q=0(?:\.0*)?\s*$/.test(v));
  const html=uri.searchParams.get('format')!=='json'&&(uri.pathname==='/status'||(browser&&!accept.includes('application/json')));
  const headers={'Cache-Control':'no-store','Vary':'Accept','X-Content-Type-Options':'nosniff'};
  if(!html){res.writeHead(200,{...headers,'Content-Type':'application/json'});return res.end(JSON.stringify(health));}
  const details=JSON.stringify(health,null,2).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');
  res.writeHead(200,{...headers,'Content-Type':'text/html; charset=utf-8','Content-Security-Policy':"default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; frame-ancestors 'none'"});
  return res.end(`<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Jest | Server Status</title><style>
  *{box-sizing:border-box}body{margin:0;background:#151020;color:#f4edff;font:16px/1.5 system-ui,sans-serif}main{max-width:680px;margin:auto;padding:48px 20px 32px}.panel{background:#211831;border:1px solid #57456f;border-radius:20px;padding:32px 22px;text-align:center}.brand{display:flex;align-items:center;justify-content:center;gap:12px;font-size:42px;font-weight:900;letter-spacing:-2px;line-height:1}.die{width:52px;height:52px;border-radius:13px;border:2px solid #af8cf5;background:#2c2145;display:grid;place-items:center}.die svg{width:37px;height:37px}.j{color:#42D8B3}.e{color:#F2C458}.s{color:#F17991}.t{color:#AA8BF5}h1{font-size:clamp(21px,5vw,30px);margin:26px 0 8px;line-height:1.3}.online{color:#65e9b6;white-space:nowrap}.dot{display:inline-block;background:#65e9b6;width:10px;height:10px;border-radius:50%;margin-right:8px;vertical-align:middle}p{color:#c0b5d1;margin:10px 0 0}h2{font-size:16px;margin:0 0 12px}section.details{margin-top:26px;padding:20px;background:#1b1429;border:1px solid #403451;border-radius:12px}pre{font:12px/1.65 ui-monospace,SFMono-Regular,Consolas,monospace;color:#d0c5e0;margin:0;white-space:pre-wrap;overflow-wrap:anywhere}a{color:#c8afff}footer{margin-top:14px;font-size:13px;color:#b4a6c6}a:focus-visible{outline:2px solid #65e9b6;outline-offset:4px}
  </style></head><body><main><header class="panel"><div class="brand" aria-label="Jest"><span class="die" aria-hidden="true"><svg viewBox="0 0 40 40"><rect x="2" y="2" width="36" height="36" rx="8" fill="#f5efff"/><g fill="#7041a9"><circle cx="11" cy="11" r="3.3"/><circle cx="29" cy="11" r="3.3"/><circle cx="20" cy="20" r="3.3"/><circle cx="11" cy="29" r="3.3"/><circle cx="29" cy="29" r="3.3"/></g></svg></span><span aria-hidden="true"><span class="j">J</span><span class="e">e</span><span class="s">s</span><span class="t">t</span></span></div><h1>Server Status - <span class="online"><span class="dot" aria-hidden="true"></span>Online</span></h1><p>The Jest multiplayer relay is responding.</p><footer>Refresh this page to check again.</footer></header><section class="details"><h2>Technical details</h2><pre>${details}</pre><footer><a href="/health?format=json">View raw JSON</a></footer></section></main></body></html>`);
 }
 // A match must be joined from an installed copy of Jest. The relay only
 // carries WebSocket messages; it never hosts a playable guest application.
 if(uri.pathname==='/'||uri.pathname==='/join'){
  res.writeHead(200,{'Content-Type':'text/plain; charset=utf-8','Cache-Control':'no-store','X-Content-Type-Options':'nosniff'});
  return res.end('Jest room relay. Open your own copy of Jest, select Online with Friends, and enter the room code.');
 }
 res.writeHead(404);res.end('Not found');
});
server.on('upgrade',(req,socket,head)=>{
 if(new URL(req.url,'http://localhost').pathname!=='/socket')return socket.destroy();
 const origin=req.headers.origin;
 if(origin){try{const url=new URL(origin);if(url.host!==req.headers.host)return socket.destroy()}catch{return socket.destroy()}}
 // Render terminates TLS at its load balancer and supplies X-Forwarded-For.
 // Prefer the forwarded client address only in a Render-managed environment.
 const forwarded=process.env.RENDER?String(req.headers['x-forwarded-for']||'').split(',')[0].trim():'';
 const client={role:null,room:null,ip:forwarded||req.socket.remoteAddress,send:null};
 const ws=acceptWebSocket(req,socket,head,msg=>handle(client,msg),details=>leave(client,details));
 if(ws){client.ws=ws;client.send=obj=>ws.send(obj);}
});
const cleanup=setInterval(()=>{
 const now=Date.now();for(const room of rooms.values())if(now-room.lastActivity>ROOM_IDLE_LIFETIME){room.host?.send({type:'expired'});destroyRoom(room,'expired')}
 for(const [ip,v]of visitors)if(now>v.reset)visitors.delete(ip);
},60000);cleanup.unref();
server.listen(PORT,HOST,()=>console.log(`Jest multiplayer relay p1-p3-ws-fragments-v0.28.6-r3-size listening on ${HOST}:${PORT} (Render WSS via the public service URL)`));
function shutdown(signal){
 for(const room of rooms.values()){try{room.host?.send({type:'hostShutdown'});room.guest?.send({type:'hostShutdown'})}catch{}}
 server.close(()=>process.exit(0));
 setTimeout(()=>process.exit(0),2000).unref();
}
if(require.main===module){process.once('SIGTERM',()=>shutdown('SIGTERM'));process.once('SIGINT',()=>shutdown('SIGINT'))};
module.exports={server,rooms};
