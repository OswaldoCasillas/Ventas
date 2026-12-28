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
const $=id=>document.getElementById(id), prefix="nicecream.prices.v1.", accessKey="nicecream.pos.access", terminal=s=>s==="confirmado"||s==="rechazado", active=new Set(), edits=new Map();
const normalize=s=>String(ncValue(s,"")).normalize("NFD").replace(/[\u0300-\u036f]/g,"").toLowerCase(), money=n=>new Intl.NumberFormat("es-MX",{style:"currency",currency:"MXN"}).format(n), scopeName=s=>s==="normal"?"Paletería Retoño":"Mercado";
const today=ncToday;
let scope=new URLSearchParams(location.search).get("scope")==="mercado"?"mercado":"normal", menu=[], loaded=false, revision=0, checking=false, loading=false;
const cat=p=>p.item.split("-").slice(0,2).join(" "), el=(tag,text,cls)=>{const n=document.createElement(tag);if(text!=null)n.textContent=text;if(cls)n.className=cls;return n}, btn=(text,fn,cls)=>{const b=el("button",text,cls);b.type="button";b.onclick=fn;return b};
function message(t,error=false){$("message").textContent=t;$("message").classList.toggle("error",error)}
function auth(){try{return sessionStorage.getItem(accessKey)||""}catch(ignored){return ""}}
function ask(){if(!$("auth").open){$("key").value=auth();$("auth").showModal()}}
$("access").onclick=ask;$("saveKey").onclick=()=>{try{sessionStorage.setItem(accessKey,$("key").value.trim());message("Clave guardada. Puedes administrar productos.");refresh()}catch(ignored){message("No se pudo guardar la clave.",true)}};
function records(){const rows=[];for(let i=0;i<localStorage.length;i++){const k=localStorage.key(i);if((k||"").startsWith(prefix)){const r=JSON.parse(localStorage.getItem(k));if((r||{}).payload)rows.push(r)}}return rows.sort((a,b)=>b.created.localeCompare(a.created))}
const read=id=>JSON.parse(localStorage.getItem(prefix+id)||"null"), save=r=>localStorage.setItem(prefix+r.payload.client_txn_id,JSON.stringify(r));
const retryable=r=>!terminal(r.status)&&!r.issue&&!active.has(r.payload.client_txn_id);
function statusText(r){return r.status==="confirmado"?"Confirmado":r.status==="rechazado"?"Rechazado":retryable(r)?"Envío sin confirmar":"Procesando"}
async function api(p){const ctl=new AbortController(),timer=setTimeout(()=>ctl.abort(),18000);try{const r=await fetch(window.APP_CONFIG.API_URL,{method:"POST",headers:{"Content-Type":"application/json",Authorization:"Bearer "+auth()},body:JSON.stringify(p),signal:ctl.signal});const j=await r.json();if(!r.ok){const e=Error(j.error||"HTTP "+r.status);e.status=r.status;throw e}return j}finally{clearTimeout(timer)}}
const isActive=p=>String(ncValue(p.activo,"1"))!=="0";
function operation(r){const p=r.payload;if(p.type==="producto_alta")return "Alta · "+money(p.precio);if(p.type==="producto_estado")return p.activo?"Reactivación":"Retiro";return money(p.precio_anterior)+" → "+money(p.precio)}
async function enqueue(p,description){try{if(records().some(r=>r.payload.scope===p.scope&&r.payload.sku===p.sku&&!terminal(r.status))){message("Este producto ya tiene un cambio pendiente.",true);return false}save({payload:p,description,status:"por enviar",created:new Date().toISOString()});render();await send(p.client_txn_id);return true}catch(ignored){message("No se pudo guardar el folio. Verifica antes de volver a enviar.",true);return false}}
function base(type){return {version:2,client_txn_id:ncID(),type,scope,fecha:today(),notas:"Administración de catálogo"}}
function toggleProduct(p){if(!auth()){ask();return}const before=isActive(p);if(!confirm((before?"¿Retirar ":"¿Reactivar ")+p.descripcion+" en "+scopeName(scope)+"?"))return;enqueue({...base("producto_estado"),sku:p.item,activo:!before,activo_anterior:before},p.descripcion)}
$("newCategory").onchange=()=>{$("newTracked").checked=$("newCategory").value.startsWith("PALETA");$("newTracked").onchange()};
$("newTracked").onchange=()=>{$("stockLabel").hidden=!$("newTracked").checked};
$("newProduct").onsubmit=async e=>{e.preventDefault();if(!auth()){ask();return}if(!loaded){message("Espera a que cargue el catálogo.",true);return}
const name=$("newName").value.trim(), price=Number($("newPrice").value), control=$("newTracked").checked, stock=control?Number($("newStock").value):0, slug=normalize(name).toUpperCase().replace(/[^A-Z0-9]+/g,"-").replace(/^-|-$/g,"").slice(0,85), sku=$("newCategory").value+"-"+slug;
if(!name||!slug||!Number.isFinite(price)||price<0||price>1e6||Math.abs(price*100-Math.round(price*100))>1e-6||!Number.isSafeInteger(stock)||stock<0||stock>1e12){message("Revisa los datos del producto.",true);return}
if(menu.some(p=>p.item===sku||normalize(p.descripcion.trim())===normalize(name))){message("El producto ya existe. Busca su nombre, incluso entre los retirados.",true);return}
if(!confirm("¿Agregar "+name+" por "+money(price)+" en "+scopeName(scope)+"?"))return;
$("createProduct").disabled=true;try{if(await enqueue({...base("producto_alta"),sku,descripcion:name,precio:price,control_stock:control,stock},name)){$("newProduct").reset();$("newTracked").onchange();$("newName").focus()}}finally{$("createProduct").disabled=false}};
function categories(){const v=$("category").value;$("category").replaceChildren(new Option("Todas",""));for(const c of [...new Set(menu.map(cat))].sort())$("category").append(new Option(c,c));if([...$("category").options].some(x=>x.value===v))$("category").value=v}
function render(){let rows;try{rows=records()}catch(ignored){message("No se puede leer el historial local. No modifiques productos hasta resolverlo.",true);return}const items=$("items"),focused=((document.activeElement||{}).dataset||{}).key;items.replaceChildren();const terms=normalize($("search").value).split(/\s+/).filter(Boolean),c=$("category").value;const list=menu.filter(p=>($("filterState").value==="all"||($("filterState").value==="active")===isActive(p))&&(!c||cat(p)===c)&&terms.every(t=>normalize(p.item+" "+p.descripcion).includes(t))).sort((a,b)=>String(a.descripcion).localeCompare(String(b.descripcion),"es"));
if(loaded)$("state").textContent=list.length+" productos · catálogo de "+scopeName(scope);
if(!list.length&&loaded)items.append(el("p","Sin coincidencias.","hint"));
for(const p of list){const key=scope+":"+p.item, pending=rows.find(r=>r.payload.scope===scope&&r.payload.sku===p.item&&!terminal(r.status)),last=rows.find(r=>r.payload.scope===scope&&r.payload.sku===p.item),card=el("article",null,"price-card"),top=el("div",null,"price-top"),name=el("div",p.descripcion||p.item,"price-name"),current=el("div","Precio actual","price-current");name.append(el("span",p.item,"sku"));current.append(el("strong",money(Number(p.precio))));top.append(name,current);card.append(top);
const form=el("form",null,"price-form"),label=el("label","Nuevo precio"),input=el("input");input.type="number";input.inputMode="decimal";input.step=".01";input.min="0";input.max="1000000";input.placeholder="0.00";input.required=true;input.dataset.key=key;input.value=ncValue(edits.get(key),"");input.disabled=!!pending;input.oninput=()=>edits.set(key,input.value);label.append(input);const submit=el("button","Guardar");submit.type="submit";submit.disabled=!!pending;form.append(label,submit);form.onsubmit=e=>{e.preventDefault();start(p,input.value)};card.append(form);const actions=el('div',null,'product-state');actions.append(el('small',isActive(p)?'En venta':'Retirado',isActive(p)?'':'status-retired'));const toggle=btn(isActive(p)?'Retirar':'Reactivar',()=>toggleProduct(p),'subtle');toggle.disabled=!!pending;actions.append(toggle);card.append(actions);
if(pending){const note=el("p",statusText(pending)+" · "+operation(pending),"price-note");if(retryable(pending))note.append(btn("Reintentar mismo folio",()=>send(pending.payload.client_txn_id),"subtle"));card.append(note)}else if((last||{}).status==="confirmado"){card.append(el("p","✓ Confirmado: "+operation(last),"price-note confirmed-note"))}else if((last||{}).status==="rechazado")card.append(el("p","Rechazado: "+(last.detail||"Verifica el precio."),"price-note"));items.append(card);if(focused===key&&!input.disabled)input.focus({preventScroll:true})}
const history=$("receipts");history.replaceChildren();const relevant=rows.filter(r=>r.payload.scope===scope);if(!relevant.length)history.append(el("p","No hay cambios de catálogo locales en esta sucursal.","hint"));for(const r of relevant.filter((r,i)=>!terminal(r.status)||i<15)){const box=el("article",null,"receipt");box.append(el("b",r.description||r.payload.sku),el("span",operation(r)+" · "+statusText(r),"status "+r.status),el("small",(r.issue?"Folio #"+r.issue+" · ":"")+r.payload.fecha),el("small",r.detail||""));if(retryable(r))box.append(btn("Reintentar mismo folio",()=>send(r.payload.client_txn_id),"subtle"));history.append(box)}
}
async function load(force=false){if(loading&&!force)return;const seq=++revision,branch=scope;loading=true;$("reload").disabled=true;try{const r=await fetch((branch==="normal"?"menu.json":"menu_mercado.json")+"?t="+Date.now(),{cache:"no-store"});if(!r.ok)throw Error("Catálogo no disponible");const data=await r.json();if(seq!==revision)return;if(!Array.isArray(data))throw Error("Catálogo inválido");const changed=!loaded||JSON.stringify(data)!==JSON.stringify(menu);menu=data;loaded=true;if(changed){categories();render()}else $("state").textContent=$("state").textContent.replace(/^No se pudo.*$/,"Catálogo actualizado.")}catch(e){if(seq===revision)$("state").textContent="No se pudo actualizar el catálogo. Toca Actualizar."}finally{if(seq===revision){loading=false;$("reload").disabled=false}}}
async function start(p,raw){if(!auth()){ask();message("Guarda la clave y vuelve a tocar Guardar.");return}const value=Number(raw);if(!raw.trim()||!Number.isFinite(value)||value<0||value>1e6||Math.abs(value*100-Math.round(value*100))>1e-6){message("Escribe un precio válido con hasta dos decimales.",true);return}if(value===Number(p.precio)){message("El precio es el mismo.");return}const branch=scope;if(!confirm("¿Cambiar "+p.descripcion+" en "+scopeName(branch)+" de "+money(Number(p.precio))+" a "+money(value)+"?"))return;
try{if(records().some(r=>r.payload.scope===branch&&r.payload.sku===p.item&&!terminal(r.status))){message("Este producto ya tiene un cambio pendiente.",true);render();return}const payload={version:2,client_txn_id:ncID(),type:"precio",scope:branch,fecha:today(),notas:"Actualización de precio desde administración",sku:p.item,precio:value,precio_anterior:Number(p.precio)};save({payload,description:p.descripcion,status:"por enviar",created:new Date().toISOString()});edits.delete(branch+":"+p.item);render();await send(payload.client_txn_id)}catch(ignored){message("No se pudo guardar el folio localmente. No registres otro cambio hasta verificar.",true)}}
function apply(r,d){Object.assign(r,{status:d.status,issue:ncValue(d.issue,r.issue),detail:d.detail||(d.status==="confirmado"?"Cambio aplicado al catálogo":"Cambio rechazado"),precio:d.precio});save(r)}
async function send(id){if(!auth()){ask();return}if(active.has(id))return;let r;try{r=read(id)}catch(ignored){return}if(!r||terminal(r.status)||r.issue)return;active.add(id);try{const retry=r.status!=="por enviar";r.status="enviando";save(r);render();if(retry){const d=await api({action:"status",client_txn_id:id,expected:r.payload}).catch(()=>null);if(d&&terminal(d.status)){apply(r,d);load();return}}const d=await api(r.payload);if(!d.ok||!d.number)throw Error("Sin folio verificable");r=read(id)||r;if(!terminal(r.status)){r.issue=d.number;r.status="pendiente";r.detail="Confirmación automática en proceso";save(r)}message("Cambio recibido. Puedes seguir trabajando.")}catch(e){r=read(id)||r;if(!terminal(r.status)){r.status="sin confirmar";r.detail=e.message;save(r)}message("No se pudo verificar el envío. Conserva el mismo folio.",true);if(e.status===401)ask()}finally{active.delete(id);render();refresh()}}
async function refresh(){if(checking||!auth())return;checking=true;let changed=false;try{for(const r of records().filter(r=>!terminal(r.status)&&!active.has(r.payload.client_txn_id))){try{const d=await api({action:"status",client_txn_id:r.payload.client_txn_id,expected:r.payload});if(terminal(d.status)){apply(read(r.payload.client_txn_id)||r,d);changed=true}}catch(e){if(e.status===401)break}}}finally{checking=false;if(changed){render();load()}}}
function select(branch){scope=branch;$("createProduct").textContent="Agregar a "+scopeName(scope);menu=[];loaded=false;$("category").value="";$("state").textContent="Cargando catálogo…";$("items").replaceChildren();document.querySelectorAll("[data-scope]").forEach(b=>b.setAttribute("aria-pressed",String(b.dataset.scope===scope)));load(true)}
document.querySelectorAll("[data-scope]").forEach(b=>b.onclick=()=>select(b.dataset.scope));$("filterState").onchange=render;$("search").oninput=render;$("category").onchange=render;$("reload").onclick=()=>{load();refresh()};window.addEventListener("storage",e=>{if((e.key||"").startsWith(prefix))render()});window.addEventListener("online",()=>{load();refresh()});document.addEventListener("visibilitychange",()=>{if(!document.hidden){load();refresh()}});setInterval(refresh,5000);setInterval(()=>{if(!document.hidden)load()},15000);select(scope);refresh();


