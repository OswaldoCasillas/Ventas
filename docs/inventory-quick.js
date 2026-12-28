"use strict";
// Compatibilidad local para Safari 12. Sin red ni almacenamiento.
function ncValue(value, fallback){return value==null?fallback:value}
function ncEntries(entries){
 var result={};
 for(const pair of entries)Object.defineProperty(result,pair[0],{value:pair[1],enumerable:true,writable:true,configurable:true});
 return result;
}
function ncToday(){
 var parts=new Intl.DateTimeFormat("en-US",{timeZone:"America/Mexico_City",year:"numeric",month:"2-digit",day:"2-digit"}).format(new Date()).match(/[0-9]+/g);
 return [parts[2],parts[0].padStart(2,'0'),parts[1].padStart(2,'0')].join('-');
}
function ncID(){
 if(crypto.randomUUID)return crypto.randomUUID();
 const bytes=crypto.getRandomValues(new Uint8Array(16));
 bytes[6]=(bytes[6]&15)|64;
 bytes[8]=(bytes[8]&63)|128;
 return Array.from(bytes,(v,i)=>([4,6,8,10].includes(i)?'-':'')+('0'+v.toString(16)).slice(-2)).join('');
}
function ncRead(file){
 if(file.text)return file.text();
 return new Promise(function(resolve,reject){
  var reader=new FileReader();
  reader.onload=function(){resolve(reader.result)};
  reader.onerror=function(){reject(reader.error)};
  reader.readAsText(file);
 });
}
function ncClone(data){return window.structuredClone?window.structuredClone(data):JSON.parse(JSON.stringify(data))}
if(!Element.prototype.replaceChildren)Object.defineProperty(Element.prototype,'replaceChildren',{configurable:true,writable:true,value:function(...children){this.textContent='';this.append(...children)}});
document.addEventListener('DOMContentLoaded',function(){
 var el=document.getElementById('auth');
 if(!el||el.showModal||el.tagName!=='DIALOG')return;
 var shade=document.createElement('div');
 shade.style.cssText='position:fixed;top:0;bottom:0;left:0;right:0;background:rgba(23,62,88,.5);z-index:9998';
 el.style.cssText='display:none;position:fixed;top:8vh;left:0;right:0;z-index:9999;width:88vw;max-width:420px;max-height:80vh;overflow:auto;margin:auto;background:white';
 el.setAttribute('role','dialog');
 el.showModal=function(){document.body.append(shade);el.style.display='block';el.open=true;el.querySelector('input').focus()};
 el.close=function(){el.style.display='none';el.open=false;shade.remove()};
 el.querySelector('form').addEventListener('submit',function(e){e.preventDefault();el.close()});
});

"use strict";
const $=id=>document.getElementById(id);
const scope=location.pathname.endsWith("inventario_mercado.html")?"mercado":"normal";
const prefix="nicecream.inventory.quick.v1."+scope+".", keyName="nicecream.pos.access";
const terminal=s=>s==="confirmado"||s==="rechazado", inflight=new Set(), quantities=new Map();
let menu=[], loading=false, refreshing=false, loaded=false, latestId="";
const retryable=r=>!terminal(r.status)&&!r.issue&&!inflight.has(r.payload.client_txn_id)&&["sin confirmar","por enviar","enviando"].includes(r.status);
const statusLabel=r=>terminal(r.status)?r.status==="confirmado"?"Confirmado":"Rechazado":retryable(r)?"Envío sin confirmar":"Procesando";
const normal=s=>String(ncValue(s,"")).normalize("NFD").replace(/[\u0300-\u036f]/g,"").toLowerCase();
const money=n=>new Intl.NumberFormat("es-MX",{style:"currency",currency:"MXN"}).format(n);
const today=ncToday;
function el(tag,text,cls){const e=document.createElement(tag);if(text!=null)e.textContent=text;if(cls)e.className=cls;return e}
function btn(text,fn,cls){const e=el("button",text,cls);e.type="button";e.onclick=fn;return e}
function msg(text,error=false){$("message").textContent=text;$("message").classList.toggle("error",error)}
function auth(){try{return sessionStorage.getItem(keyName)||""}catch(ignored){return ""}}
function askKey(){if(!$("auth").open){$("key").value=auth();$("auth").showModal()}}
$("access").onclick=askKey;
$("saveKey").onclick=()=>{try{sessionStorage.setItem(keyName,$("key").value.trim());msg("Clave guardada en esta sesión. Puedes registrar los ajustes.");refresh()}catch(ignored){msg("No se pudo guardar la clave.",true)}};
function records(){const a=[];for(let i=0;i<localStorage.length;i++){const k=localStorage.key(i);if(k&&k.startsWith(prefix)){const r=JSON.parse(localStorage.getItem(k));if(r&&r.payload)a.push(r)}}return a.sort((a,b)=>b.created.localeCompare(a.created))}
function read(id){return JSON.parse(localStorage.getItem(prefix+id)||"null")}
function persist(r){localStorage.setItem(prefix+r.payload.client_txn_id,JSON.stringify(r))}
function safeRecords(){try{return records()}catch(ignored){msg("No se puede leer el historial local. No registres ajustes hasta resolverlo.",true);return []}}
async function api(payload){const ctl=new AbortController(),timer=setTimeout(()=>ctl.abort(),18000);try{const r=await fetch(window.APP_CONFIG.API_URL,{method:"POST",headers:{"Content-Type":"application/json",Authorization:"Bearer "+auth()},body:JSON.stringify(payload),signal:ctl.signal});let d;try{d=await r.json()}catch(ignored){throw Error("Respuesta no verificable")};if(!r.ok){const e=Error(d.error||"HTTP "+r.status);e.status=r.status;throw e}return d}finally{clearTimeout(timer)}}
function desc(r){const p=r.payload;return (p.modo==="set"?"Fijar en ":p.valor>0?"Agregar ":"Restar ")+Math.abs(p.valor)+" piezas"}
function render(){const rows=safeRecords(),mode=$("mode").value,term=normal($("search").value).split(/\s+/).filter(Boolean);const products=$("products"),focused=((document.activeElement||{}).dataset||{}).sku;products.replaceChildren();
const list=menu.filter(p=>term.every(t=>normal(p.item+" "+p.descripcion).includes(t))).sort((a,b)=>String(a.descripcion).localeCompare(String(b.descripcion),"es"));
if(loaded)$("loadState").textContent=list.length+" productos · stock publicado";
if(!list.length&&loaded)products.append(el("p","Sin coincidencias.","hint"));
for(const p of list){const tracked=String(p.control_stock)!=="0",pending=rows.find(r=>r.payload.sku===p.item&&!terminal(r.status));const card=el("article",null,"item"),top=el("div",null,"item-top"),name=el("div"),stock=el("div",null,"stock"+(Number(p.stock)===0&&tracked?" zero":""));name.append(el("div",p.descripcion||p.item,"item-name"),el("div",money(Number(p.precio))+" · "+p.item,"item-meta"));if(tracked)stock.append(el("b",String(p.stock)),el("span","piezas"));else stock.append(el("span","Sin control"));top.append(name,stock);card.append(top);
if(tracked){const form=el("form",null,"item-form"),label=el("label",mode==="set"?"Conteo real":"Piezas"),input=el("input");input.dataset.sku=p.item;input.type="number";input.inputMode="numeric";input.min=mode==="set"?"0":"1";input.max="1000000000000";input.step="1";input.placeholder=mode==="set"?"0":"Cantidad";input.required=true;input.value=quantities.get(p.item)||"";input.disabled=!!pending;input.oninput=()=>quantities.set(p.item,input.value);label.append(input);const submit=el("button",mode==="set"?"Fijar":mode==="subtract"?"Restar":"Agregar");submit.type="submit";submit.disabled=!!pending;form.append(label,submit);form.onsubmit=e=>{e.preventDefault();start(p,input.value)};card.append(form);if(pending){const status=el("p",retryable(pending)?"Envío sin confirmar.":"Procesando automáticamente…","item-state");if(retryable(pending))status.append(btn("Reintentar mismo folio",()=>send(pending.payload.client_txn_id),"subtle"));card.append(status)}else{const last=rows.find(r=>r.payload.sku===p.item);if((last||{}).status==="confirmado")card.append(el("p","✓ Confirmado · "+desc(last)+(last.stock!=null?" · "+last.stock+" piezas al confirmar":""),"item-state"));else if((last||{}).status==="rechazado")card.append(el("p","Rechazado: "+(last.detail||"Revisa el ajuste"),"item-state"))}}
products.append(card);if(focused===p.item){const field=card.querySelector("input");if(field&&!field.disabled)field.focus({preventScroll:true})}}
const receipts=$("receipts");receipts.replaceChildren();const shown=rows.filter((r,i)=>!terminal(r.status)||i<12);if(!shown.length)receipts.append(el("p","Sin ajustes registrados en este dispositivo.","hint"));for(const r of shown){const a=el("article",null,"receipt");a.append(el("b",r.description||r.payload.sku),el("span",desc(r)+" · "+statusLabel(r),"status "+r.status),el("small",(r.issue?"Folio #"+r.issue+" · ":"")+r.payload.fecha),el("small",r.detail||""));if(r.status==="confirmado"&&r.stock!=null)a.append(el("small","Existencia al confirmar: "+r.stock+" piezas"));if(retryable(r))a.append(btn("Reintentar mismo folio",()=>send(r.payload.client_txn_id),"subtle"));receipts.append(a)}
}
async function load(){if(loading)return;loading=true;$("reload").disabled=true;try{const r=await fetch((scope==="normal"?"menu.json":"menu_mercado.json")+"?t="+Date.now(),{cache:"no-store"});if(!r.ok)throw Error();const data=await r.json();if(!Array.isArray(data))throw Error();const changed=!loaded||JSON.stringify(menu)!==JSON.stringify(data);menu=data;loaded=true;if(changed)render();else {const terms=normal($("search").value).split(/\s+/).filter(Boolean);$("loadState").textContent=menu.filter(p=>terms.every(t=>normal(p.item+" "+p.descripcion).includes(t))).length+" productos · stock publicado"}}catch(ignored){$("loadState").textContent="No se pudo recargar el catálogo. Intenta nuevamente."}finally{loading=false;$("reload").disabled=false}}
async function start(p,raw){if(!auth()){askKey();msg("Guarda tu clave y vuelve a tocar el botón del producto.");return}const value=Number(raw),mode=$("mode").value;if(raw.trim()===""||!Number.isSafeInteger(value)||value>1e12||value<(mode==="set"?0:1)){msg("Escribe una cantidad entera válida.",true);return}
if(mode==="set"&&!confirm("¿Fijar "+p.descripcion+" en "+value+" piezas? Esto reemplaza las existencias al procesar el ajuste."))return;
if(mode==="subtract"&&!confirm("¿Restar "+value+" piezas de "+p.descripcion+"?"))return;
try{if(records().some(r=>r.payload.sku===p.item&&!terminal(r.status))){msg("Ya existe un ajuste pendiente para este producto.",true);render();return}
const payload={version:2,client_txn_id:ncID(),type:"ajuste",scope,fecha:today(),notas:mode==="set"?"Conteo físico desde inventario":mode==="subtract"?"Salida por ajuste directo":"Entrada de piezas desde inventario",sku:p.item,modo:mode==="set"?"set":"delta",valor:mode==="subtract"?-value:value};const r={payload,description:p.descripcion,created:new Date().toISOString(),status:"por enviar"};persist(r);latestId=payload.client_txn_id;quantities.delete(p.item);render();await send(payload.client_txn_id)}catch(e){msg("No se pudo guardar el ajuste localmente. No se envió un nuevo folio.",true)}}
async function send(id){if(!auth()){askKey();return}if(inflight.has(id))return;let r;try{r=read(id)}catch(ignored){msg("No se pudo recuperar el folio.",true);return}if(!r||terminal(r.status)||r.issue)return;inflight.add(id);
try{const retry=r.status!=="por enviar";r.status="enviando";persist(r);render();if(retry){const status=await api({action:"status",client_txn_id:id,expected:r.payload}).catch(()=>null);if(status&&terminal(status.status)){Object.assign(r,{status:status.status,issue:status.issue,detail:status.detail||"Confirmado por el sistema",stock:status.stock});persist(r);load();return}}const d=await api(r.payload);if(!d.ok||!d.number)throw Error("No se recibió un folio verificable");r=read(id)||r;if(!terminal(r.status)){r.issue=d.number;r.status="pendiente";r.detail="Solicitud recibida. Esperando confirmación.";persist(r)}msg("Ajuste recibido. Se confirma automáticamente; puedes seguir agregando otros productos.",false)}
catch(e){try{r=read(id)||r;if(!terminal(r.status)){r.status="sin confirmar";r.detail=e.message;persist(r)}}catch(ignored){}msg("No se pudo verificar el envío. Consulta el estado; si sigue sin confirmar, reintenta el mismo folio.",true);if(e.status===401)askKey()}finally{inflight.delete(id);render();refresh()}}
async function refresh(){if(refreshing||!auth())return;refreshing=true;let change=false;try{for(const r of records().filter(r=>!terminal(r.status)&&!inflight.has(r.payload.client_txn_id))){try{const d=await api({action:"status",client_txn_id:r.payload.client_txn_id,expected:r.payload});if(terminal(d.status)){const current=read(r.payload.client_txn_id)||r;Object.assign(current,{status:d.status,issue:ncValue(d.issue,current.issue),detail:d.detail||"Confirmado por el sistema",stock:d.stock});persist(current);change=true;if(current.payload.client_txn_id===latestId)msg(current.status==="confirmado"?"✓ Ajuste confirmado. La existencia publicada se actualizará automáticamente.":"Ajuste rechazado: "+(current.detail||"Revisa los datos."),current.status==="rechazado")}}catch(e){if(e.status===401)break}}}catch(ignored){msg("No se pudo consultar el estado local.",true)}finally{refreshing=false;if(change){render();load()}}}
$("title").textContent=scope==="normal"?"Inventario Paletería Retoño":"Inventario Mercado";$(scope==="normal"?"general":"mercado").setAttribute("aria-current","page");
$("search").oninput=render;$("mode").onchange=()=>{quantities.clear();$("modeHint").textContent=$("mode").value==="set"?"Escribe el total contado físicamente. Reemplaza el stock.":$("mode").value==="subtract"?"Escribe las piezas que salen. Se descuentan del inventario.":"Escribe las piezas que llegan y toca Agregar. No se reemplaza el stock existente.";render()};$("reload").onclick=()=>{load();refresh()};
window.addEventListener("storage",e=>{if(e.key&&e.key.startsWith(prefix))render()});window.addEventListener("online",()=>{refresh();load()});document.addEventListener("visibilitychange",()=>{if(!document.hidden){refresh();load()}});window.addEventListener("pageshow",()=>{refresh();load()});setInterval(refresh,5000);setInterval(()=>{if(!document.hidden)load()},15000);load();refresh();


