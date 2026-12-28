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
const $=id=>document.getElementById(id), make=(t,s,c)=>{const e=document.createElement(t);if(s!=null)e.textContent=s;if(c)e.className=c;return e}, fmt=n=>new Intl.NumberFormat("es-MX",{style:"currency",currency:"MXN"}).format(n/100);
const KEY="nicecream.cierre.mercado.v1",DRAFT=KEY+".draft", methods=["efectivo","tarjeta","transferencia"];
const cents=n=>Math.round(Number(n)*100), whole=n=>Number.isSafeInteger(n)&&n>=0, validMoney=n=>Number.isFinite(n)&&n>=0&&n<=1e6&&Math.abs(n*100-Math.round(n*100))<1e-6;
const today=ncToday;
let rows=[],pending=null,busy=false,loaded=false;
function read(k){try{return JSON.parse(localStorage.getItem(k)||"null")}catch(ignored){return null}}
function write(k,v){localStorage.setItem(k,JSON.stringify(v))}
function status(s,error=false){$("status").textContent=s;$("status").classList.toggle("error",error)}
function auth(){return sessionStorage.getItem("nicecream.pos.access")||""}
function requestKey(){$("key").value=auth();$("auth").showModal()}
$("access").onclick=requestKey;$("saveKey").onclick=()=>{sessionStorage.setItem("nicecream.pos.access",$("key").value);setTimeout(check,50)};
async function api(p){const controller=new AbortController(),timer=setTimeout(()=>controller.abort(),18000);try{const r=await fetch(window.APP_CONFIG.API_URL,{method:"POST",headers:{"Content-Type":"application/json",Authorization:"Bearer "+auth()},body:JSON.stringify(p),signal:controller.signal});const j=await r.json();if(!r.ok){if(r.status===401)requestKey();throw Error(j.error||"HTTP "+r.status)}return j}finally{clearTimeout(timer)}}
const norm=s=>String(s).normalize("NFD").replace(/[\u0300-\u036f]/g,"").toLowerCase();
function draft(){return {day:$("day").value,mode:$("mode").value,notes:$("notes").value,expected:expectedIds.map(k=>$(k).value),rows:rows.map(r=>({item:r.item,before:r.before,after:r.after,waste:r.waste,groups:r.groups,custom:r.custom}))}}
function saveDraft(){if(!pending&&loaded){try{write(DRAFT,draft())}catch(ignored){status("No se pudo guardar el borrador. No se enviará sin almacenamiento.",true)}}}
const expectedIds=["cashExpected","cardExpected","transferExpected"];
function automatic(r){if(!r.custom){const n=r.before-r.after-r.waste;r.groups=n>0?[{cantidad:n,precio:r.price,metodo_pago:"efectivo"}]:[]}}
function numeric(value,min=0,step="1"){const e=make("input");e.type="number";e.inputMode=step==="1"?"numeric":"decimal";e.min=min;e.step=step;e.value=value;return e}
function label(s,e){const l=make("label",s);l.append(e);return l}
function btn(s,fn){const b=make("button",s,"subtle");b.type="button";b.onclick=fn;return b}
function drawRow(r){
 const card=make("article",null,"row");r.card=card;const head=make("div",null,"row-head");const title=make("h3",r.name);head.append(title,make("small","Disponible: "+r.before+" · "+fmt(cents(r.price))));card.append(head);
 const count=numeric($("mode").value==="final"?r.after:Math.max(0,r.before-r.after-r.waste));const waste=numeric(r.waste);let countLabel=label($("mode").value==="final"?"Quedan":"Vendidas",count);const grid=make("div",null,"counts");grid.append(countLabel,label("Merma / consumo (sin cobro)",waste));card.append(grid);
 const diff=make("div",null,"difference"),box=make("div",null,"breakdown");card.append(diff);
 const detail=btn("Desglosar precio / pago",()=>{r.custom=true;box.hidden=!box.hidden;if(!box.hidden)renderGroups()});card.append(detail,box);box.hidden=!r.custom;
 function renderGroups(){box.replaceChildren();for(let i=0;i<r.groups.length;i++){const g=r.groups[i],a=make("div",null,"allocation"),q=numeric(g.cantidad),p=numeric(g.precio,0,".01"),m=make("select");for(const method of methods){const o=make("option",method);o.value=method;m.append(o)}m.value=g.metodo_pago;const update=()=>{g.cantidad=q.value===""?NaN:Number(q.value);g.precio=p.value===""?NaN:Number(p.value);g.metodo_pago=m.value;recalc()};q.oninput=p.oninput=m.onchange=update;a.append(label("Piezas",q),label("Precio c/u",p),label("Cobro",m),btn("Quitar",()=>{r.groups.splice(i,1);renderGroups();recalc()}));box.append(a)}box.append(btn("+ Otro precio o pago",()=>{r.groups.push({cantidad:0,precio:r.price,metodo_pago:"efectivo"});renderGroups();recalc()}),btn("Restaurar precio normal",()=>{r.custom=false;automatic(r);box.hidden=true;renderGroups();recalc()}))}
 function change(kind){const c=count.value===""?NaN:Number(count.value),w=waste.value===""?NaN:Number(waste.value);if($("mode").value==="final")r.after=c;else r.after=r.before-c-w;r.waste=w;automatic(r);if(r.custom)renderGroups();recalc()}
 count.oninput=()=>change("count");waste.oninput=()=>change("waste");r.update=()=>{const sold=r.before-r.after-r.waste;diff.textContent="Vendidas "+sold+" · Final "+r.after;diff.classList.toggle("error",!rowOK(r));if(!r.custom&&!box.hidden)renderGroups()};if(r.custom)renderGroups();card.append(make("small","", "hint"));return card
}
function rowOK(r){return whole(r.after)&&r.after<=r.before&&whole(r.waste)&&r.waste<=r.before-r.after&&r.groups.every(g=>whole(g.cantidad)&&g.cantidad>0&&validMoney(g.precio)&&methods.includes(g.metodo_pago))&&r.groups.reduce((s,g)=>s+g.cantidad,0)+r.waste===r.before-r.after}
function filter(){const t=norm($("search").value);for(const r of rows)r.card.hidden=!norm(r.name+" "+r.item).includes(t)||($("changedOnly").checked&&r.after===r.before&&r.waste===0)}
function recalc(){let total={efectivo:0,tarjeta:0,transferencia:0},sold=0,waste=0,errors=0;for(const r of rows){if(!rowOK(r))errors++;else{sold+=r.before-r.after-r.waste;waste+=r.waste;for(const g of r.groups)total[g.metodo_pago]+=g.cantidad*cents(g.precio)}if(r.update)r.update()}let sum=Object.values(total).reduce((a,b)=>a+b,0);$("totals").textContent=sold+" vendidas · "+waste+" merma · "+fmt(sum);$("methods").textContent=methods.map(m=>m+": "+fmt(total[m])).join(" · ");const mismatches=expectedIds.map((id,i)=>$(id).value!==""&&(!validMoney(Number($(id).value))||cents($(id).value)!==total[methods[i]])?methods[i]:null).filter(Boolean);$("targetResult").textContent=mismatches.length?"Diferencia con lo esperado: "+mismatches.join(", "):"Importes calculados: "+fmt(sum);$("targetResult").classList.toggle("error",!!mismatches.length);$("submit").disabled=busy||!!pending||!loaded||errors>0||mismatches.length>0||!(sold+waste)||!$("reviewed").checked||!$("day").value;saveDraft();return {sold,waste,sum,errors,mismatches}}
function render(){const list=$("list");list.replaceChildren();for(const r of rows){automatic(r);list.append(drawRow(r))}filter();recalc()}
async function load(){if(busy||pending)return;busy=true;try{const r=await fetch("menu_mercado.json?t="+Date.now(),{cache:"no-store"});if(!r.ok)throw Error("No se pudo leer inventario");const m=await r.json();const next=m.filter(x=>String(x.control_stock)!=="0"&&String(x.activo)!=="0"&&(x.item.startsWith("PALETA-")||x.item==="PALETAS-PERRO")&&!x.item.includes("MINI")).map(x=>({item:x.item,name:x.descripcion,before:Number(x.stock),after:Number(x.stock),price:Number(x.precio),waste:0,custom:false,groups:[]})).sort((a,b)=>a.name.localeCompare(b.name,"es"));if(next.some(x=>!whole(x.before)||!validMoney(x.price))||new Set(next.map(x=>x.item)).size!==next.length)throw Error("Catálogo inválido");const d=read(DRAFT);if(d&&d.rows&&d.rows.every(old=>next.some(n=>n.item===old.item&&n.before===old.before))){$("day").value=d.day||today();$("mode").value=d.mode||"final";$("notes").value=d.notes||"";expectedIds.forEach((id,i)=>$(id).value=(d.expected||[])[i]||"");for(const n of next){const old=d.rows.find(x=>x.item===n.item);if(old)Object.assign(n,old)}}else if(d){status("El inventario cambió. El borrador anterior no se aplicó; revisa el nuevo conteo.",true);localStorage.removeItem(DRAFT)}
 rows=next;loaded=true;const total=rows.reduce((s,x)=>s+x.before,0);$("stockInfo").textContent=rows.length+" sabores · "+total+" paletas disponibles al cargar. Confirma que corresponda al inventario real antes de cerrar.";$("editor").hidden=$("targetPanel").hidden=$("bar").hidden=false;render()}catch(e){status(e.message,true)}finally{busy=false;recalc()}}
function showPending(){if(!pending)return;$("bar").hidden=false;$("editor").hidden=$("targetPanel").hidden=true;$("submit").disabled=true;$("submit").hidden=true;$("retry").hidden=!!pending.issue||busy;$("totals").textContent="Cierre "+pending.payload.fecha+" · "+(pending.issue?"Folio #"+pending.issue:"Por confirmar");$("methods").textContent="El mismo folio evita volver a descontar.";$("reviewed").parentElement.hidden=true}
async function send(){if(busy||!pending)return;if(!auth()){requestKey();return}busy=true;showPending();try{const r=await api(pending.payload);if(!r.ok||!r.number)throw Error("No se recibió folio");pending.issue=r.number;write(KEY,pending);status("Recibido. Esperando confirmación del inventario.")}catch(e){status("Envío sin confirmar: "+e.message+". Reintenta el mismo folio.",true)}finally{busy=false;showPending();check()}}
async function check(){if(!pending||busy||!auth())return;busy=true;try{const r=await api({action:"status",client_txn_id:pending.payload.client_txn_id,expected:pending.payload});if(r.status==="confirmado"||r.status==="rechazado"){status(r.status==="confirmado"?"Cierre confirmado · Folio #"+r.issue+" · "+fmt(cents(r.total)):"Cierre rechazado: "+r.detail,r.status==="rechazado");pending=null;localStorage.removeItem(KEY);localStorage.removeItem(DRAFT);rows=[];loaded=false;$("bar").hidden=true;$("reviewed").parentElement.hidden=false;$("reviewed").checked=false;$("submit").hidden=false;return}}catch(e){status("Aún no se pudo comprobar el folio: "+e.message,true)}finally{busy=false;if(pending)showPending()}}
$("submit").onclick=()=>{if(busy||pending)return;const a=recalc();if(a.errors||a.mismatches.length||!$("reviewed").checked||!a.sold&&!a.waste)return;if(!auth()){requestKey();return}const payload={version:2,client_txn_id:ncID(),type:"cierre_mercado",scope:"mercado",fecha:$("day").value,notas:$("notes").value.trim()||"Cierre por conteo físico",items:rows.filter(r=>r.after!==r.before).map(r=>({item:r.item,stock_anterior:r.before,stock_final:r.after,merma:r.waste,ventas:r.groups}))};if(!confirm("Confirmar "+a.sold+" paletas vendidas y "+a.waste+" de merma por "+fmt(a.sum)+"?"))return;try{pending={payload};write(KEY,pending);showPending();send()}catch(e){pending=null;status("No se pudo guardar el folio localmente: "+e.message,true)}};
$("retry").onclick=send;$("reload").onclick=()=>{if(pending)return;if(loaded&&!confirm("¿Recargar el inventario publicado? Si cambió el stock se descartará el borrador."))return;load()};$("mode").onchange=render;$("search").oninput=$("changedOnly").onchange=filter;$("reviewed").onchange=recalc;$("day").onchange=$("notes").oninput=recalc;for(const k of expectedIds)$(k).oninput=recalc;
$("day").value=today();pending=read(KEY);if(pending){showPending();check()}else load();setInterval(check,5000);document.addEventListener("visibilitychange",()=>{if(!document.hidden)check()});


