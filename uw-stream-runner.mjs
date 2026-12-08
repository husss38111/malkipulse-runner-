import WebSocket from 'ws';
import {randomUUID} from 'node:crypto';
const ORIGIN='https://malkipulse.com';
const key=process.env.UW_STREAM_RUNNER_KEY,providerKey=process.env.UNUSUAL_WHALES_API_KEY;
if(!providerKey)throw Error('Missing provider credential');
if(!key||key.length<32)throw Error('Missing stream runner credential');
const instance=randomUUID(),prices=new Map(),quotes=new Map(),sentAt=new Map(),movement=new Map(),channels=new Set();
let socket,state='disconnected',connectedAt=null,stopped=false,lastLease=0,retry=1000,apiKey,lastFrame=0,flushing=false,pongAt=0,historyProbed=false,accessExpiresAt=null,paid=false;
const log=(event,extra={})=>console.log(JSON.stringify({event,...extra}));
async function post(path,body){
 const r=await fetch(ORIGIN+'/api/uw-stream/'+path,{method:'POST',headers:{'content-type':'application/json','x-uw-stream-key':key},body:JSON.stringify({instance,protocolVersion:2,...body}),redirect:'error',signal:AbortSignal.timeout(10000)});
 if(!r.ok){await r.body?.cancel();throw Object.assign(Error('Stream receiver request failed'),{status:r.status});}
 return r.json();
}
async function verifyDaily(){
 for(const ticker of ['MNTS','BOOM','AAPL']){
  try{
   const r=await fetch('https://api.unusualwhales.com/api/stock/'+ticker+'/ohlc/1d?timeframe=2Y&limit=2500',{headers:{authorization:'Bearer '+providerKey,accept:'application/json','User-Agent':'MalkiPulse-Internal-Evaluation/1.0'},redirect:'error',signal:AbortSignal.timeout(15000)});
   if(!r.ok){await r.body?.cancel();log('daily-history',{ticker,status:r.status});continue;}
   const text=await r.text();if(text.length>1500000)throw Error('size');
   const data=JSON.parse(text),items=Array.isArray(data.data)?data.data:[];
   const days=[...new Set(items.filter(row=>row.market_time==='r'&&/^\d{4}-\d{2}-\d{2}$/.test(row.date)).map(row=>row.date))].sort();
   log('daily-history',{ticker,status:200,rawRows:items.length,regularDays:days.length,lastDate:days.at(-1)||null,fields:items[0]?Object.keys(items[0]):[]});
  }catch(e){log('daily-history',{ticker,state:'unavailable',error:e.name});}
 }
}
export function selectStreamRows(input,{now,sentAt,movement,limit=200}){
 const fresh=input.filter(x=>x.time<=now&&now-x.time<=120000&&x.price>0&&x.price<=60);
 const selected=new Map(),take=(list,count)=>{let added=0;for(const row of list){if(selected.size>=limit||added>=count)break;if(!selected.has(row.ticker)){selected.set(row.ticker,row);added++;}}};
 take([...fresh].sort((a,b)=>b.volume-a.volume),Math.floor(limit*.4));
 const gain=row=>{const base=movement.get(row.ticker);return base&&base.at<row.time&&row.time-base.at<=120000?(row.price/base.price-1)*100:0};
 take([...fresh].filter(row=>gain(row)>0).sort((a,b)=>gain(b)-gain(a)||b.volume-a.volume),Math.floor(limit*.3));
 take([...fresh].sort((a,b)=>(sentAt.get(a.ticker)||0)-(sentAt.get(b.ticker)||0)||b.time-a.time||a.ticker.localeCompare(b.ticker)),limit-selected.size);
 for(const row of selected.values())sentAt.set(row.ticker,now);
 return [...selected.values()];
}
function rows(){
 const now=Date.now();for(const [symbol,row] of prices)if(now-row.time>120000){prices.delete(symbol);sentAt.delete(symbol);movement.delete(symbol);quotes.delete(symbol);}
 return selectStreamRows([...prices.values()],{now,sentAt,movement}).map(row=>({...row,...quotes.get(row.ticker)}));
}
async function report(){await post('ingest',{state,connectedAt,channels:[...channels],rows:rows()});}
function message(raw){
 if(typeof raw!=='string'||raw.length>1000000)return;
 let frame;try{frame=JSON.parse(raw)}catch{return}
 if(!Array.isArray(frame)||frame.length!==2)return;
 lastFrame=Date.now();const [channel,p]=frame;
 if(!['price','quotes'].includes(channel)||!p||typeof p!=='object')return;
 if(p.status){if(p.status==='ok'){channels.add(channel);state=channels.size===2?'subscribed':'connected';retry=1000;log('channel-joined',{channel});}else{state='access-denied';log('channel-denied',{channel});socket?.close();}return;}
 if(!/^[A-Z][A-Z0-9.-]{0,14}$/.test(p.ticker||''))return;
 if(channel==='price'){
  const price=Number(p.close),volume=Number(p.vol),time=Number(p.time),now=Date.now();
  if(!Number.isFinite(price)||price<=0||price>60||!Number.isSafeInteger(volume)||volume<0||!Number.isSafeInteger(time)||time>now||now-time>120000)return;
  if(!prices.has(p.ticker)||prices.get(p.ticker).time<=time){
   const base=movement.get(p.ticker);if(!base||time-base.at>120000)movement.set(p.ticker,{price,at:time});
   prices.set(p.ticker,{ticker:p.ticker,price,volume,time});
  }
  if(prices.size>20000)prices.delete(prices.keys().next().value);
 }else{
  const bid=Number(p.bid),ask=Number(p.ask);
  if(!Number.isFinite(bid)||bid<=0||!Number.isFinite(ask)||ask<bid||bid>60)return;
  quotes.set(p.ticker,{bid,ask,quoteReceivedAt:Date.now()});
  if(quotes.size>20000)quotes.delete(quotes.keys().next().value);
 }
}
async function renewLease(){
 const lease=await post('bootstrap',{});
 paid=lease.accessMode==='paid-internal';
 accessExpiresAt=lease.expiresAt;
 if(paid?accessExpiresAt!==null:!Number.isSafeInteger(accessExpiresAt)||accessExpiresAt<=Date.now())throw Error('Invalid stream access lease');
 lastLease=Date.now();
}
async function connect(){
 await renewLease();apiKey=providerKey;
 const url=new URL('wss://api.unusualwhales.com/socket');url.searchParams.set('token',apiKey);
 await new Promise(resolve=>{
  channels.clear();socket=new WebSocket(url,{headers:{'User-Agent':'MalkiPulse-Internal-Evaluation/1.0'},handshakeTimeout:15000,maxPayload:1000000});const current=socket;
  const timeout=setTimeout(()=>current.close(),15000);
  current.addEventListener('open',()=>{clearTimeout(timeout);state='connected';connectedAt=Date.now();lastFrame=Date.now();pongAt=Date.now();log('socket-connected');if(!paid&&!historyProbed){historyProbed=true;verifyDaily().catch(()=>log('history-check-failed'));}for(const channel of ['price','quotes'])current.send(JSON.stringify({channel,msg_type:'join'}));});
  current.on('pong',()=>{pongAt=Date.now();});
  current.addEventListener('message',e=>message(e.data));
  current.on('unexpected-response',(_request,response)=>{log('socket-handshake-rejected',{status:response.statusCode});response.resume();current.terminate();});
  current.addEventListener('error',()=>{log('socket-error');current.close();});
  current.addEventListener('close',()=>{clearTimeout(timeout);state='disconnected';channels.clear();log('socket-closed');resolve();});
 });
 apiKey=null;
}
const interval=setInterval(async()=>{
 if(stopped||flushing)return;
 if(accessExpiresAt!==null&&Date.now()>=accessExpiresAt){socket?.close();return;}
 if(!socket||socket.readyState!==WebSocket.OPEN)return;
 flushing=true;
 try{
  if(Date.now()-pongAt>45000){socket.terminate();return;}
  socket.ping();
  if(Date.now()-lastLease>=10000)await renewLease();
  await report();
  // Quiet out-of-session sockets are allowed. Transport close/errors trigger reconnect.
 }catch(e){log('receiver-error',{status:e.status||null});state='disconnected';socket?.close();}finally{flushing=false;}
},5000);
for(const signal of ['SIGTERM','SIGINT'])process.on(signal,()=>{stopped=true;clearInterval(interval);socket?.close();setTimeout(()=>process.exit(0),2000).unref();});
while(!stopped){
 try{await connect()}catch(e){log(e.status===410?'awaiting-site-activation':'connect-failed',{status:e.status||null});if(e.status===410)retry=60000;}
 if(stopped)break;await new Promise(r=>setTimeout(r,retry));retry=Math.min(60000,retry*2);
}
clearInterval(interval);log('runner-stopped');
