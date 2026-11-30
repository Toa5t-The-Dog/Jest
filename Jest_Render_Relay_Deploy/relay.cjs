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
const rooms=new Map(),visitors=new Map();
const ALPHABET='ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
const MAX_ROOMS=100,ROOM_IDLE_LIFETIME=6*3600*1000;
// Host state messages can exceed the historical 5.6 KB cap. Preserve a
// 48 KiB application-level limit and the separate 1 KiB guest-action limit.
const MAX_HOST_PAYLOAD_BYTES=49152;
// A brief host network outage must not destroy a live match. The host game
// remains in its existing local process; no private state goes to the relay.
const HOST_GRACE_MS=Number.isFinite(Number(process.env.JEST_HOST_GRACE_MS))
 ? Math.max(1000,Math.min(180000,Number(process.env.JEST_HOST_GRACE_MS))) : 120000;
function destroyRoom(room,reason='hostLeft'){
 if(rooms.get(room.code)!==room)return;
 rooms.delete(room.code);clearTimeout(room.hostExpiryTimer);room.hostExpiryTimer=null;
 clearTimeout(room.unjoinedExpiryTimer);room.unjoinedExpiryTimer=null;
 if(room.host){room.host.room=null;room.host.role=null}
 if(room.guest){room.guest.send({type:reason});room.guest.room=null;room.guest.role=null}
 room.host=null;room.guest=null;room.guestTicket=null;room.hostTicket=null;
}

function code(){let s;do{s=Array.from(crypto.randomBytes(6),b=>ALPHABET[b%ALPHABET.length]).join('')}while(rooms.has(s));return s}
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
 if(client.role==='host'){
  if(client.explicitLeave)destroyRoom(room);
  else if(room.host===client){
   room.host=null;room.hostResumeUntil=Date.now()+HOST_GRACE_MS;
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
// Temporary compatibility mode: existing clients require an echo of their own version.
// Keep the actual host version separate; legacy clients can omit the field.
const validGameVersion=v=>typeof v==='string'&&/^\d{1,4}\.\d{1,3}\.\d{1,3}$/.test(v);
const versionFields=(room,message)=>({hostVersion:validGameVersion(message.gameVersion)?message.gameVersion:null,actualHostVersion:room.gameVersion,versionEnforcement:false});
function handle(client,message){
 if(!message||typeof message!=='object'||Array.isArray(message))return client.send({type:'error',error:'Invalid message'});
 const type=message.type;
 if(type==='create'){
  if(!recent(client.ip))return client.send({type:'error',error:'Too many room requests. Try again later.'});
  if(client.room)return client.send({type:'error',error:'Leave your existing room first'});
  if(rooms.size>=MAX_ROOMS)return client.send({type:'error',error:'Lobby service is full'});
  const room={code:code(),host:client,gameVersion:validGameVersion(message.gameVersion)?message.gameVersion:null,hostTicket:crypto.randomBytes(32).toString('hex'),
   hostResumeUntil:0,hostExpiryTimer:null,guest:null,guestTicket:null,guestName:null,guestReady:false,
   guestEverJoined:false,unjoinedExpiryTimer:null,created:Date.now(),lastActivity:Date.now()};rooms.set(room.code,room);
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
  const room=rooms.get(String(message.code||'').trim().toUpperCase());
  const provided=typeof message.hostReconnectToken==='string'?message.hostReconnectToken:'';
  if(!room||room.host||Date.now()>room.hostResumeUntil||
     !/^[a-f0-9]{64}$/.test(provided)||
     !crypto.timingSafeEqual(Buffer.from(room.hostTicket,'hex'),Buffer.from(provided,'hex')))
    return client.send({type:'error',error:'Host seat unavailable or reconnect token invalid'});
  room.host=client;room.hostResumeUntil=0;clearTimeout(room.hostExpiryTimer);room.hostExpiryTimer=null;
  room.lastActivity=Date.now();client.role='host';client.room=room;client.explicitLeave=false;
  client.send({type:'hostResumed',code:room.code,...versionFields(room,message),guestConnected:!!room.guest,
    guestName:room.guestName,guestReady:room.guestReady===true});
  room.guest?.send({type:'hostResumed'});
  return;
 }
 if(type==='join'){
  if(client.room)return client.send({type:'error',error:'Already in a room'});
  if(!recent(client.ip))return client.send({type:'error',error:'Too many attempts. Try again later.'});
  const room=rooms.get(String(message.code||'').trim().toUpperCase());
  if(!room)return client.send({type:'error',error:'Room not found'});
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
  room.guestReady=false;room.host.send({type:'guestJoined',name});
  return client.send({type:'joined',code:room.code,...versionFields(room,message),name,reconnectToken:room.guestTicket});
 }
 if(type==='leave'){
  client.explicitLeave=true;leave(client);return client.send({type:'left'});
 }
 if(!client.room)return client.send({type:'error',error:'Join a room first'});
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
 if(uri.pathname==='/health')return(res.writeHead(200,{'Content-Type':'application/json','Cache-Control':'no-store'}),res.end(JSON.stringify({ok:true,service:'jest-room-relay',relayRevision:'p1-p3-ws-fragments-v0.28.6-r3-size',releaseVersion:'0.28.34',gameVersionCheck:false,versionEnforcement:false,versionCompatibility:true,maxFrameBytes:65536,maxMessageBytes:65536,maxHostPayloadBytes:49152})));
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
