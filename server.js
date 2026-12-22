'use strict';
const http = require('http');
const crypto = require('crypto');
const { WebSocketServer, WebSocket } = require('ws');
const PORT = Number(process.env.PORT || 8080);
const MAX_PLAYERS = 10;
const rooms = new Map();
const clients = new Map();
const weapons = {
  glock:[26,4,55,400], usps:[35,4,60,352], deagle:[63,3,70,267], p250:[38,4,55,400], fiveseven:[32,4,58,400],
  ak47:[36,4,90,600], m4a4:[33,4,90,666], m4a1s:[33,4,90,600], galil:[30,4,85,666], famas:[30,4,85,666],
  awp:[115,1.6,140,41], ssg08:[88,1.8,130,48], scar20:[80,1.8,130,240], knife:[55,1.15,3.2,90], nova:[26,2,28,68], xm1014:[20,2,26,171],
  mag7:[30,2,22,71], m249:[32,4,95,750], negev:[35,4,95,800]
};
const spawns = { T:[[21,2.56,-15],[23,2.56,-15],[25,2.62,-15],[21,2.56,-13],[23,2.56,-13],[25,2.62,-13]], C:[[-23,2.56,-15],[-21,2.56,-15],[-19,2.56,-15],[-23,2.56,-13],[-21,2.56,-13],[-19,2.56,-13]] };
const now = () => Date.now();
const safeName = s => String(s || 'OPERATOR').replace(/[<>\u0000-\u001f]/g,'').trim().slice(0,18) || 'OPERATOR';
function send(ws, obj){ if(ws.readyState===WebSocket.OPEN) ws.send(JSON.stringify(obj)); }
function roomCode(){ let c; do c=crypto.randomBytes(3).toString('hex').toUpperCase(); while(rooms.has(c)); return c; }
function pubRoom(r){ return {t:'room',code:r.code,host:r.host,players:[...r.players.values()].map(p=>({id:p.id,name:p.name,team:p.team,ready:p.ready,platform:p.platform,ping:p.ping}))}; }
function broadcast(r,obj,except){ for(const p of r.players.values()) if(p.id!==except) send(p.ws,obj); }
function updateRoom(r){ const m=pubRoom(r); broadcast(r,m); }
function leave(p){ const r=p.room; if(!r)return; r.players.delete(p.id); p.room=null; if(r.host===p.id){ const n=r.players.values().next().value; r.host=n?n.id:null; } broadcast(r,{t:'left',id:p.id}); if(!r.players.size)rooms.delete(r.code); else updateRoom(r); }
function assignTeam(r,team){ const counts={T:0,C:0}; for(const p of r.players.values())counts[p.team]++; if(team!=='T'&&team!=='C')team=counts.T<=counts.C?'T':'C'; return team; }
function spawnPlayers(r){ const out=[]; const counts={T:0,C:0}; for(const p of r.players.values()){const a=spawns[p.team],i=counts[p.team]++%a.length;out.push({id:p.id,p:a[i],team:p.team});p.x=a[i][0];p.y=a[i][1];p.z=a[i][2];p.hp=100;p.armor=100;p.alive=true;p.kills=0;p.deaths=0;p.lastShot=0;p.ammo={};}return out; }
function phase(r,p,time=0){broadcast(r,{t:'phase',p,round:r.round,score:r.score,time,freeze:p==='freeze'?3:0,spawns:p==='freeze'?r.spawns:undefined});}
function startRound(r){ r.bomb=null; if(r.players.size<2){broadcast(r,{t:'error',msg:'Для матча нужно минимум 2 игрока'});return;} r.phase='freeze';r.spawns=spawnPlayers(r);phase(r,'freeze',3); clearTimeout(r.timer);r.timer=setTimeout(()=>{if(!rooms.has(r.code))return;r.phase='live';r.roundEnds=now()+115000;phase(r,'live',115);},3000); }
function endRound(r,winner){ if(r.phase!=='live')return;r.bomb=null;r.phase='roundend'; if(winner)r.score[winner]++;broadcast(r,{t:'phase',p:'roundend',round:r.round,score:r.score,time:4,winner:winner||'T',reason:winner?'Команда победила':'Время вышло'});if(r.score.T>=5||r.score.C>=5){setTimeout(()=>{broadcast(r,{t:'matchend',score:r.score});r.phase='idle';},4200);}else{r.round++;setTimeout(()=>{if(r.players.size>=2)startRound(r);},4200);} }
function snap(r){const p=[...r.players.values()].map(x=>({id:x.id,name:x.name,team:x.team,p:[x.x,x.y,x.z],y:x.yaw||0,c:x.c?1:0,a:x.alive?1:0,h:x.hp,ar:x.armor,g:x.ping||0,k:x.kills,d:x.deaths,w:x.primary||'ak47'}));broadcast(r,{t:'snap',p,s:r.score,time:r.phase==='live'?Math.max(0,Math.ceil((r.roundEnds-now())/1000)):3,phase:r.phase});}
function rayHit(shooter,origin,dir,target,range){ if(!target.alive||target.team===shooter.team)return null;const vx=target.x-origin[0],vy=(target.y+1.1)-origin[1],vz=target.z-origin[2];const t=vx*dir[0]+vy*dir[1]+vz*dir[2];if(t<0||t>range)return null;const dx=vx-t*dir[0],dy=vy-t*dir[1],dz=vz-t*dir[2];return Math.hypot(dx,dy,dz)<0.62?{t,head:Math.abs(target.y+1.65-(origin[1]+t*dir[1]))<.23}:null;}
function onMessage(p,m){if(!m||typeof m!=='object'||typeof m.t!=='string')return;const r=p.room;
 switch(m.t){
  case 'hello':p.name=safeName(m.name);p.platform=/mobile|android|iphone/i.test(p.ua)?'MOBILE':'WEB';send(p.ws,{t:'welcome',id:p.id});break;
  case 'ping':send(p.ws,{t:'pong',ts:m.ts});break;
  case 'create':{if(p.room)leave(p);const code=roomCode();const nr={code,host:p.id,players:new Map(),phase:'idle',round:1,score:{T:0,C:0},timer:null,bomb:null};rooms.set(code,nr);p.room=nr;p.team='T';p.ready=false;p.x=0;p.y=0;p.z=0;p.alive=true;nr.players.set(p.id,p);updateRoom(nr);break;}
  case 'join':{const code=String(m.code||'').toUpperCase().slice(0,8),rr=rooms.get(code);if(!rr){send(p.ws,{t:'error',msg:'Комната не найдена'});break;}if(rr.players.size>=MAX_PLAYERS){send(p.ws,{t:'error',msg:'Комната заполнена'});break;}if(p.room)leave(p);p.room=rr;p.name=safeName(m.name||p.name);p.team=assignTeam(rr);p.ready=false;p.alive=true;rr.players.set(p.id,p);updateRoom(rr);break;}
  case 'team':if(r&&['T','C'].includes(m.team)&&r.phase==='idle'){p.team=m.team; p.ready=false;updateRoom(r);}break;
  case 'ready':if(r&&r.phase==='idle'){p.ready=!!m.v;updateRoom(r);}break;
  case 'start':if(r&&r.host===p.id&&r.phase==='idle'){const t=[...r.players.values()].some(x=>x.team==='T'),c=[...r.players.values()].some(x=>x.team==='C');if(!t||!c)send(p.ws,{t:'error',msg:'Нужен игрок в каждой команде'});else startRound(r);}break;
  case 'loadout':if(r){p.primary=String(m.primary||'ak47').slice(0,20);p.secondary=String(m.secondary||'usps').slice(0,20);}break;
  case 'state':if(r&&Array.isArray(m.p)&&m.p.length===3&&m.p.every(Number.isFinite)){p.x=Math.max(-45,Math.min(45,m.p[0]));p.y=Math.max(-3,Math.min(8,m.p[1]));p.z=Math.max(-45,Math.min(45,m.p[2]));p.yaw=Number(m.y)||0;p.c=!!m.c;p.alive=!!m.a;}break;
  case 'shoot':{if(!r||r.phase!=='live'||!p.alive||!Array.isArray(m.o)||!Array.isArray(m.d)||m.d.length>12)break;const w=weapons[m.w]||weapons.ak47,interval=60000/w[3];if(now()-p.lastShot<interval*.72)break;p.lastShot=now();broadcast(r,{t:'shot',id:p.id,o:m.o,d:m.d[0]||[0,0,-1],w:m.w},p.id);for(const d of m.d){if(!Array.isArray(d)||d.length!==3)continue;let best=null;for(const q of r.players.values()){if(q===p)continue;const h=rayHit(p,m.o,d,q,w[2]);if(h&&(!best||h.t<best.h.t))best={q,h};}if(best){const dmg=Math.round(w[0]*(best.h.head?w[1]:1)* (best.q.armor>0?.78:1));best.q.hp=Math.max(0,best.q.hp-dmg);best.q.armor=Math.max(0,best.q.armor-dmg*.45);const dead=best.q.hp<=0;if(dead){best.q.alive=false;best.q.deaths++;p.kills++;}broadcast(r,{t:'hit',a:p.id,v:best.q.id,h:best.q.hp,d:dmg,k:dead,head:best.h.head,w:m.w});if(dead)broadcast(r,{t:'left',id:'__none__'});}}break;}
  case 'plant':{
    if(!r||r.phase!=='live'||!p.alive)break;
    if(p.team!=='T'){send(p.ws,{t:'error',msg:'Только ШТУРМ может закладывать бомбу'});break;}
    if(r.bomb){send(p.ws,{t:'error',msg:'Бомба уже заложена'});break;}
    const sites=[{name:'A',x:25,z:-19},{name:'B',x:-21,z:-19}];
    const site=sites.find(s=>Math.hypot(p.x-s.x,p.z-s.z)<=7.2);
    if(!site){send(p.ws,{t:'error',msg:'Закладывать можно только на площадке A или B'});break;}
    r.bomb={site:site.name,by:p.id,ends:now()+40000};
    broadcast(r,{t:'bombplant',site:site.name,by:p.id,ends:r.bomb.ends});
    break;
  }
  case 'reload':break;
  case 'leave':leave(p);break;
 }
}
const server=http.createServer((req,res)=>{res.writeHead(200,{'content-type':'application/json','access-control-allow-origin':'*'});res.end(JSON.stringify({name:'NAMER multiplayer server',status:'online',rooms:rooms.size}));});
const wss=new WebSocketServer({server,maxPayload:16*1024});
wss.on('connection',(ws,req)=>{const p={id:crypto.randomUUID(),ws,ua:req.headers['user-agent']||'',name:'OPERATOR',room:null,team:'T',ready:false,x:0,y:0,z:0,hp:100,armor:100,alive:true,kills:0,deaths:0,ping:0,lastShot:0};clients.set(p.id,p);ws.on('message',raw=>{try{onMessage(p,JSON.parse(raw.toString()));}catch(e){send(ws,{t:'error',msg:'Некорректный запрос'});}});ws.on('close',()=>{leave(p);clients.delete(p.id);});ws.on('error',()=>{leave(p);clients.delete(p.id);});});
setInterval(()=>{for(const r of rooms.values()){if(r.phase==='live'&&r.bomb&&now()>=r.bomb.ends){broadcast(r,{t:'bombexplode',site:r.bomb.site});endRound(r,'T');}else if(r.phase==='live'&&!r.bomb&&now()>=r.roundEnds)endRound(r,null);snap(r);}},50);
server.listen(PORT,'0.0.0.0',()=>console.log('NAMER server listening on '+PORT));
