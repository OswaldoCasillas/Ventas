"use strict";
const $=id=>document.getElementById(id), keyName="nicecream.pos.outbox.v2", draftName="nicecream.pos.draft.v2";
const labels={venta:"Venta",merma:"Merma / regalo",produccion:"Producción",abasto:"Abasto",ajuste:"Ajuste",correccion:"Corrección",cancelacion:"Cancelación"};
let ticketVisible=false,lastSubmittedId="";
const terminal=s=>["confirmado","rechazado"].includes(s);
const retryable=r=>!terminal(r.status)&&!r.issue&&["sin confirmar","por enviar","enviando"].includes(r.status)&&!sending.has(r.payload.client_txn_id);
const statusLabel=r=>terminal(r.status)?r.status==="confirmado"?"Confirmado":"Rechazado":retryable(r)?"Envío sin confirmar":"Procesando";
let draftId=crypto.randomUUID(),outbox=[],cart=[],menu=[],category="",limit=60,loading=0,busy=false,storageOK=true;
const args=new URLSearchParams(location.search);
const today=()=>new Intl.DateTimeFormat("en-CA",{timeZone:"America/Mexico_City",year:"numeric",month:"2-digit",day:"2-digit"}).formatToParts(new Date()).filter(p=>["year","month","day"].includes(p.type)).reduce((a,p)=>(a[p.type]=p.value,a),{});
const dateToday=()=>{const t=today();return [t.year,t.month,t.day].join("-")};
const cents=n=>Math.round(Number(n)*100);
const money=n=>new Intl.NumberFormat("es-MX",{style:"currency",currency:"MXN"}).format(n);
const paymentType=()=>["venta","correccion"].includes($("type").value);
const normal=s=>String(s||"").normalize("NFD").replace(/[\u0300-\u036f]/g,"").toLowerCase();
function node(tag,text,cls){const e=document.createElement(tag);if(text!=null)e.textContent=text;if(cls)e.className=cls;return e}
function button(text,fn,cls){let b=node("button",text,cls);b.type="button";b.onclick=fn;return b}
function read(k,fallback){try{return JSON.parse(localStorage.getItem(k)||"null")??fallback}catch{storageOK=false;return fallback}}
function save(k,value){try{localStorage.setItem(k,JSON.stringify(value));return true}catch{storageOK=false;$("message").textContent="No hay almacenamiento disponible. No envíes movimientos hasta resolverlo.";return false}}
function draft(){return {draftId,type:$("type").value,scope:$("scope").value,fecha:$("fecha").value,metodo_pago:$("payment").value,notas:$("notes").value,ref:$("ref").value,sku:$("sku").value,mode:$("mode").value,value:$("value").value,cart}}
function saveDraft(){save(draftName,draft())}
function auth(){try{return sessionStorage.getItem("nicecream.pos.access")||""}catch{return ""}}
function requestKey(){$("key").value=auth();$("auth").showModal()}
$("access").onclick=requestKey;
$("saveKey").onclick=()=>{try{sessionStorage.setItem("nicecream.pos.access",$("key").value)}catch{}setTimeout(refresh,50)};
async function api(p){
 const controller=new AbortController(), timer=setTimeout(()=>controller.abort(),18000);
 try{
 const r=await fetch(window.APP_CONFIG.API_URL,{method:"POST",headers:{"Content-Type":"application/json",Authorization:"Bearer "+auth()},body:JSON.stringify(p),signal:controller.signal});
 let data;try{data=await r.json()}catch{throw Error("Respuesta no verificable")}
 if(!r.ok){if(r.status===401&&p.action!=="status")requestKey();throw Error(data.error||"HTTP "+r.status)}
 $("connection").textContent="Conectado";return data;
 }finally{clearTimeout(timer)}
}
function switchTab(tab){for(const id of ["sale","history","reports"])$(id).hidden=id!==tab;document.querySelectorAll("[data-tab]").forEach(b=>b.classList.toggle("active",b.dataset.tab===tab));if(tab==="history")refresh()}
document.querySelectorAll("[data-tab]").forEach(b=>b.onclick=()=>switchTab(b.dataset.tab));
function cat(i){const p=i.split("-");return p.slice(0,Math.min(p.length,2)).join(" ")}
async function catalog(preserve=false){
 const request=++loading;if(!preserve){$("products").textContent="Cargando catálogo…";menu=[];}
 try{const r=await fetch(($("scope").value==="mercado"?"menu_mercado.json":"menu.json")+"?t="+Date.now(),{cache:"no-store"});if(!r.ok)throw Error();const m=await r.json();if(request!==loading)return;const seen=new Set();const next=m.filter(x=>x.item&&Number.isFinite(Number(x.precio))&&!seen.has(x.item)&&seen.add(x.item));const changed=JSON.stringify(next)!==JSON.stringify(menu);menu=next;if(!preserve){category="";limit=60}if(changed||!preserve)renderCatalog()}catch{if(request===loading&&!preserve)$("products").textContent="No se pudo cargar el catálogo. Recarga la página."}
}
function renderCatalog(){
 const chips=$("categories");chips.replaceChildren();
 for(const c of ["",...new Set(menu.map(x=>cat(x.item)))])chips.append(button(c||"Todos",()=>{category=c;limit=60;renderCatalog()},c===category?"active":""));
 const term=normal($("search").value).split(/\s+/).filter(Boolean);
 const list=menu.filter(x=>(["produccion","abasto","ajuste"].includes($("type").value)?String(x.control_stock)!=="0":true)&&(!category||cat(x.item)===category)&&term.every(t=>normal(x.item+" "+x.descripcion).includes(t)));
 $("catalogCount").textContent=list.length+" productos";$("products").replaceChildren();
 for(const p of list.slice(0,limit)){const b=button(null,()=>add(p),"product");b.append(node("strong",p.descripcion||p.item),node("span",paymentType()?money(Number(p.precio))+(String(p.control_stock)==="0"?"":" · "+p.stock+" disp."):(String(p.control_stock)==="0"?"Sin control":"Stock: "+p.stock)));$("products").append(b)}
 if(!list.length)$("products").append(node("p","Sin coincidencias","hint"));
 $("more").hidden=list.length<=limit;
}
function add(p){if($("type").value==="ajuste"){$("sku").value=p.item;saveDraft();$("value").focus();return}
 if($("type").value==="cancelacion")return;
 const price=paymentType()?Number(p.precio):0;
 let x=cart.find(x=>x.item===p.item&&x.precio===price);if(x)x.cantidad++;else cart.push({item:p.item,descripcion:p.descripcion||p.item,cantidad:1,precio:price});renderCart();saveDraft()}
function restoreInvalidPromos(){
 for(const tag of ["water","sugar","mini"]){const group=cart.filter(x=>x.promoTag===tag),n=group.reduce((sum,x)=>sum+x.cantidad,0);const need=tag==="sugar"?4:5;if(group.length&&n!==need){for(const x of group){x.precio=x.promoOriginal;delete x.promoOriginal;delete x.promoTag;}$("message").textContent="Se quitó una promoción porque cambió la cantidad de piezas.";}}
}
function renderCart(){
 restoreInvalidPromos();
 const box=$("cart");box.replaceChildren();
 if(!cart.length&&!["ajuste","cancelacion"].includes($("type").value))box.append(node("p","Selecciona productos para comenzar.","hint"));
 cart.forEach((x,i)=>{const line=node("div",null,"line"),details=node("div"),controls=node("div",null,"quantity");
 details.append(node("strong",x.descripcion||x.item),node("small",x.item));
 if(paymentType()){const l=node("label","Precio unitario");const input=node("input");input.type="number";input.min="0";input.step=".01";input.inputMode="decimal";input.value=x.precio;input.className="price-input";input.onchange=()=>{if(input.value===""||!Number.isFinite(Number(input.value))||Number(input.value)<0){input.value=x.precio;return}delete x.promoOriginal;delete x.promoTag;x.precio=cents(input.value)/100;renderCart();saveDraft()};l.append(input);details.append(l)}
 controls.append(button("−",()=>{if(--x.cantidad===0)cart.splice(i,1);renderCart();saveDraft()}),node("b",x.cantidad),button("+",()=>{x.cantidad++;renderCart();saveDraft()}));line.append(details,controls);box.append(line)});
 $("units").textContent=cart.reduce((s,x)=>s+x.cantidad,0)+" piezas";
 if($("jumpCart")){$("jumpCart").textContent="Ver ticket · "+$("units").textContent; $("jumpCart").hidden=!cart.length||ticketVisible;}
 $("total").textContent=paymentType()?money(cart.reduce((s,x)=>s+cents(x.precio)*x.cantidad,0)/100):"—";
}
function applyPromo(matches,pack,unit,tag){const eligible=cart.filter(x=>matches(x.item));const count=eligible.reduce((n,x)=>n+x.cantidad,0);if(count!==pack){$("message").textContent="La promoción exige exactamente "+pack+" piezas elegibles en el ticket.";return}for(const x of eligible){if(!x.promoTag)x.promoOriginal=x.precio;x.promoTag=tag;x.precio=unit;}renderCart();saveDraft();$("message").textContent="Promoción aplicada a "+pack+" piezas; se descuenta cada sabor individualmente."}
$("promoWater").onclick=()=>applyPromo(s=>s.startsWith("PALETA-AGUA-")&&!s.includes("PREMIUM")&&!s.includes("CHAMOY")&&!s.includes("FRUTOS-ROJOS"),5,20,"water");
const sugarWater=new Set(["FRESA","FRESA-CHAMOY","GROSELLA","GUANABANA","LIMON","LIMON-CHAMOY","LIMON-MENTA","MANGO"]);
$("promoSugar").onclick=()=>applyPromo(s=>s.startsWith("PALETA-SIN-AZUCAR-")&&sugarWater.has(s.slice("PALETA-SIN-AZUCAR-".length)),4,37.5,"sugar");
$("promoMini").onclick=()=>applyPromo(s=>s==="PALETA-MINI-MINI-AGUA",5,6,"mini");
function setup(){const t=$("type").value;$("promos").hidden=t!=="venta"||$("scope").value!=="normal";$("ticketTitle").textContent=labels[t];$("paymentLabel").hidden=!paymentType();$("refFields").hidden=!["correccion","cancelacion"].includes(t);$("adjustFields").hidden=t!=="ajuste";$("catalog").hidden=t==="cancelacion";$("notesLabel").firstChild.textContent=["ajuste","correccion","cancelacion"].includes(t)?"Motivo obligatorio":"Notas";$("submit").textContent=t==="venta"?"Registrar venta":"Enviar movimiento";renderCart();renderCatalog()}
function resetDraft(){draftId=crypto.randomUUID();cart=[];$("notes").value="";$("sku").value="";$("value").value="";$("ref").value="";$("fecha").value=dateToday();renderCart();saveDraft()}
$("clear").onclick=()=>{if(!cart.length||confirm("¿Vaciar el ticket actual?"))resetDraft()};
for(const id of ["fecha","payment","notes","ref","sku","mode","value"])$(id).addEventListener("change",saveDraft);
let lastType,lastScope;
function changeContext(){if(cart.length&&!confirm("Cambiar de sucursal o movimiento vaciará el ticket. ¿Continuar?")){$("type").value=lastType;$("scope").value=lastScope;return}cart=[];$("sku").value="";$("ref").value="";lastType=$("type").value;lastScope=$("scope").value;setup();saveDraft();catalog()}
$("scope").onchange=changeContext;$("type").onchange=changeContext;$("search").oninput=()=>{limit=60;renderCatalog()};$("more").onclick=()=>{limit+=60;renderCatalog()};
function payload(){const d=draft(),t=d.type,p={version:2,client_txn_id:draftId,type:t,scope:d.scope,fecha:d.fecha,notas:d.notas.trim()};
 if(!p.fecha)throw Error("Selecciona fecha");
 if(["ajuste","correccion","cancelacion"].includes(t)&&!p.notas)throw Error("Escribe el motivo");
 if(["correccion","cancelacion"].includes(t)){if(!/^\d+$/.test(d.ref))throw Error("Escribe el número de issue original");p.issue_ref=d.ref}
 if(t==="ajuste"){if(!d.sku||d.value===""||!Number.isSafeInteger(Number(d.value)))throw Error("Selecciona producto y cantidad entera");Object.assign(p,{sku:d.sku,modo:d.mode,valor:Number(d.value)})}
 else if(t!=="cancelacion"){if(!cart.length)throw Error("Agrega productos");p.items=cart.map(x=>({item:x.item,cantidad:x.cantidad,...(paymentType()?{precio:x.precio}:{})}))}
 if(paymentType())p.metodo_pago=d.metodo_pago;
 if(t==="abasto"&&d.scope!=="normal")throw Error("El abasto parte de General");
 return p}
function updateCount(){$("pendingCount").textContent=outbox.filter(x=>!["confirmado","rechazado"].includes(x.status)).length||""}
function persist(){const current=read(keyName,[]);for(const r of current){const local=outbox.find(x=>x.payload.client_txn_id===r.payload.client_txn_id);if(!local)outbox.push(r);else if(terminal(r.status)&&!terminal(local.status))Object.assign(local,r);else if(r.issue&&!local.issue&&!terminal(local.status))Object.assign(local,r);}save(keyName,outbox);updateCount();renderReceipts()}
let sending=new Set();
async function send(rec){if(sending.has(rec.payload.client_txn_id)||terminal(rec.status)||rec.issue)return;const old=read(keyName,[]).find(x=>x.payload.client_txn_id===rec.payload.client_txn_id);if(old&&(old.issue||terminal(old.status))){Object.assign(rec,old);persist();refresh();return}const retry=rec.status!=="por enviar";sending.add(rec.payload.client_txn_id);rec.status="enviando";persist();
 try{if(retry){const status=await api({action:"status",client_txn_id:rec.payload.client_txn_id,expected:rec.payload}).catch(()=>null);if(status&&terminal(status.status)){Object.assign(rec,{status:status.status,issue:status.issue,detail:status.detail||"Aplicado y verificado",total:status.total});catalog(true);return}}const r=await api(rec.payload);if(!r.ok||!r.number)throw Error("No se recibió folio de GitHub");rec.issue=r.number;rec.status="pendiente";rec.detail="Recibido. Confirmación automática en proceso."}
 catch(e){rec.status="sin confirmar";rec.detail=e.message;$("connection").textContent="Sin confirmar"}finally{sending.delete(rec.payload.client_txn_id);persist();refresh()}}
$("submit").onclick=async()=>{if(busy)return;if(!auth()){requestKey();return}if(!storageOK){$("message").textContent="No se puede guardar el folio localmente.";return}
 try{const p=payload();const existing=read(keyName,[]).find(r=>r.payload.client_txn_id===p.client_txn_id);if(existing){throw Error("Este ticket ya tiene un folio guardado. Revisa Movimientos antes de continuar.");}const rec={payload:p,status:"por enviar",created:new Date().toISOString()};busy=true;$("submit").disabled=true;outbox.unshift(rec);
 if(!save(keyName,outbox)){outbox.shift();return}lastSubmittedId=p.client_txn_id;resetDraft();persist();$("message").textContent="Enviando movimiento…";await send(rec);$("message").textContent=rec.status==="confirmado"?"✓ Movimiento confirmado.":rec.status==="rechazado"?"Rechazado: "+rec.detail:rec.status==="pendiente"?"Recibido. Se confirma automáticamente; puedes continuar.":"Envío sin confirmar. Consulta Movimientos antes de reintentar."}
 catch(e){$("message").textContent=e.message}finally{busy=false;$("submit").disabled=false}};
function renderReceipts(){const box=$("receipts");box.replaceChildren();if(!outbox.length)box.append(node("p","Sin movimientos en este dispositivo.","hint"));
 for(const rec of outbox){const p=rec.payload,r=node("article",null,"receipt");r.append(node("b",labels[p.type]+" · "+(p.scope==="normal"?"General":"Mercado")),node("span",statusLabel(rec),"status "+rec.status),node("small",(rec.issue?"Issue #"+rec.issue+" · ":"")+p.fecha+" · "+p.client_txn_id),node("small",rec.detail||""));
 if(retryable(rec))r.append(button("Reintentar mismo folio",()=>{if(!auth())requestKey();else send(rec)},"subtle"));
 if(rec.status==="confirmado"&&rec.total!=null)r.append(node("strong",money(Number(rec.total))));
 box.append(r)}}
let refreshing=false;
async function refresh(){if(refreshing||!auth())return;refreshing=true;
 try{for(const rec of outbox.filter(r=>!["confirmado","rechazado","enviando"].includes(r.status))){try{const r=await api({action:"status",client_txn_id:rec.payload.client_txn_id,expected:rec.payload});if(["confirmado","rechazado"].includes(r.status)){Object.assign(rec,{status:r.status,issue:r.issue,detail:r.detail||"Aplicado y verificado",total:r.total});persist();if(rec.payload.client_txn_id===lastSubmittedId)$("message").textContent=rec.status==="confirmado"?"✓ Movimiento confirmado.":"Movimiento rechazado: "+rec.detail;catalog(true)}}catch(e){$("connection").textContent="Sin verificar";break}}}finally{refreshing=false}}
$("refresh").onclick=()=>{refresh();catalog(true)};setInterval(refresh,5000);setInterval(()=>{if(!document.hidden)catalog(true)},15000);window.addEventListener("online",()=>{refresh();catalog(true)});document.addEventListener("visibilitychange",()=>{if(!document.hidden){refresh();catalog(true)}});window.addEventListener("pageshow",refresh);
function loadLegacy(){const raw=args.get("data");if(!raw)return false;try{const d=JSON.parse(raw);$("type").value="correccion";$("scope").value=d.scope==="mercado"?"mercado":"normal";$("fecha").value=d.fecha||dateToday();$("ref").value=String(d.issue||"").split("/").pop();$("payment").value=d.metodo_pago||"efectivo";cart=(d.items||[]).map(x=>({...x,precio:Number(x.precio),cantidad:Number(x.cantidad)}));return true}catch{return false}}
$("loadOriginal").onclick=()=>{$("message").textContent="Abre la venta desde Consultas → Ventas y selecciona Corregir esta venta. El folio identifica una sola operación."};
$("jumpCart").onclick=()=>$("ticket").scrollIntoView({behavior:"smooth",block:"start"});
if("IntersectionObserver" in window)new IntersectionObserver(([entry])=>{ticketVisible=entry.isIntersecting;$("jumpCart").hidden=!cart.length||ticketVisible;},{threshold:0.15}).observe($("ticket"));
outbox=read(keyName,[]);outbox.forEach(r=>{if(r.status==="enviando")r.status="sin confirmar"});const d=read(draftName,{});draftId=d.draftId||draftId;
$("fecha").value=d.fecha||dateToday();$("scope").value=d.scope||"normal";$("type").value=d.type||"venta";$("payment").value=d.metodo_pago||"efectivo";$("notes").value=d.notas||"";$("ref").value=d.ref||"";$("sku").value=d.sku||"";$("mode").value=d.mode||"set";$("value").value=d.value||"";cart=d.cart||[];
if((!cart.length||!args.has("data")||confirm("¿Reemplazar el carrito actual por la venta a corregir?"))&&!loadLegacy()&&args.has("type")&&!cart.length){if(labels[args.get("type")])$("type").value=args.get("type");if(["normal","mercado"].includes(args.get("scope")))$("scope").value=args.get("scope");if(args.has("sku"))$("sku").value=args.get("sku")}
lastType=$("type").value;lastScope=$("scope").value;if(outbox.some(r=>r.payload.client_txn_id===draftId))resetDraft();setup();catalog();saveDraft();updateCount();renderReceipts();refresh();

