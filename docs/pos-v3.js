"use strict";
// Safari 12: keep secure, unique transaction IDs even without randomUUID.
function newTxnId(){
 if(crypto.randomUUID)return crypto.randomUUID();
 const bytes=crypto.getRandomValues(new Uint8Array(16));
 bytes[6]=(bytes[6]&15)|64;
 bytes[8]=(bytes[8]&63)|128;
 return Array.from(bytes,(v,i)=>([4,6,8,10].includes(i)?'-':'')+('0'+v.toString(16)).slice(-2)).join('');
}
if(!Element.prototype.replaceChildren){
 Object.defineProperty(Element.prototype,'replaceChildren',{configurable:true,writable:true,value:function(...children){
  this.textContent='';
  this.append(...children);
 }});
}
function setupDialog(el){
 if(typeof el.showModal==='function')return;
 el.setAttribute('role','dialog');
 el.setAttribute('aria-modal','true');
 const shade=document.createElement('div');
 shade.className='dialog-shade';
 el.showModal=function(){
  document.body.append(shade);
  el.setAttribute('open','');
  const first=el.querySelector('input,button');
  if(first)first.focus();
 };
 el.close=function(){el.removeAttribute('open');shade.remove()};
 const form=el.querySelector('form');
 if(form)form.onsubmit=function(e){e.preventDefault();el.close()};
}
setupDialog(document.getElementById('auth'));
const $=id=>document.getElementById(id), keyName="nicecream.pos.outbox.v2", draftName="nicecream.pos.draft.v2";
const labels={venta:"Venta",merma:"Merma / regalo",produccion:"Producción",abasto:"Abasto",ajuste:"Ajuste",correccion:"Corrección",cancelacion:"Cancelación"};
let lastSubmittedId="", screen="home", operations=false, subcat="";
const terminal=s=>["confirmado","rechazado"].includes(s);
const retryable=r=>!terminal(r.status)&&!r.issue&&["sin confirmar","por enviar","enviando"].includes(r.status)&&!sending.has(r.payload.client_txn_id);
const statusLabel=r=>terminal(r.status)?r.status==="confirmado"?"Confirmado":"Rechazado":retryable(r)?"Envío sin confirmar":"Procesando";
let draftId=newTxnId(),outbox=[],cart=[],menu=[],category="",limit=60,loading=0,busy=false,storageOK=true;
const args=new URLSearchParams(location.search);
const today=()=>{if(!Intl.DateTimeFormat.prototype.formatToParts){const [month,day,year]=new Intl.DateTimeFormat("en-US",{timeZone:"America/Mexico_City",year:"numeric",month:"2-digit",day:"2-digit"}).format(new Date()).split("/");return {year,month,day}}return new Intl.DateTimeFormat("en-CA",{timeZone:"America/Mexico_City",year:"numeric",month:"2-digit",day:"2-digit"}).formatToParts(new Date()).filter(p=>["year","month","day"].includes(p.type)).reduce((a,p)=>(a[p.type]=p.value,a),{});};
const dateToday=()=>{const t=today();return [t.year,t.month,t.day].join("-")};
const cents=n=>Math.round(Number(n)*100);
const money=n=>new Intl.NumberFormat("es-MX",{style:"currency",currency:"MXN"}).format(n);
const paymentType=()=>["venta","correccion"].includes($("type").value);
const normal=s=>String(s||"").normalize("NFD").replace(/[\u0300-\u036f]/g,"").toLowerCase();
function node(tag,text,cls){const e=document.createElement(tag);if(text!=null)e.textContent=text;if(cls)e.className=cls;return e}
function button(text,fn,cls){let b=node("button",text,cls);b.type="button";b.onclick=fn;return b}
function read(k,fallback){try{const v=JSON.parse(localStorage.getItem(k)||"null");return v==null?fallback:v}catch{storageOK=false;return fallback}}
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
function showScreen(next){screen=next;document.querySelector("main").dataset.screen=next;for(const id of ["home","sale","history","reports"])$(id).hidden=id!==(next==="products"||next==="checkout"||next==="operations"?"sale":next);$("screenNav").hidden=next==="home";$("goProducts").hidden=next==="home";$("goHome").hidden=next==="home";$("goProducts").textContent=next==="checkout"?"← Atrás · Productos":"← Atrás";$("screenTitle").textContent=({home:"Punto de venta",products:"Seleccionar productos",checkout:"Cobrar venta",operations:"Otros movimientos",history:"Movimientos",reports:"Consultas"})[next];$("stepLabel").textContent=next==="products"?"1 de 2 · Productos":next==="checkout"?"2 de 2 · Pago":"";$("saleContext").hidden=next==="checkout";$("typeLabel").hidden=next!=="operations";$("catalog").hidden=next==="checkout"||$("type").value==="cancelacion";$("ticket").hidden=next==="products";$("saleBar").hidden=next!=="products";if(next==="home"){$("homeScope").value=$("scope").value;$("resumeHint").hidden=!cart.length;$("resumeHint").textContent=cart.length?"Tienes un ticket sin terminar. Puedes continuar sin perderlo.":"";$("startSale").textContent=cart.length&&$("type").value==="venta"?"Continuar cobro →":"Cobrar →"}if(next==="history")refresh();renderCart();window.scrollTo(0,0)}
function enterSale(other=false){const target=other?"merma":"venta",branch=other?$("scope").value:$("homeScope").value;if((cart.length||$("sku").value||$("ref").value)&&($("type").value!==target&&!other||$("scope").value!==branch||other&&$("type").value==="venta")&&!confirm("Hay un movimiento sin terminar. ¿Descartarlo y continuar?"))return;
if($("scope").value!==branch||(!other&&$("type").value!=="venta")||(other&&$("type").value==="venta")){resetDraft();$("scope").value=branch;$("type").value=target;lastScope=branch;lastType=target;category="";subcat="";catalog()}operations=other;setup();saveDraft();showScreen(other?"operations":"products")}
$("startSale").onclick=()=>enterSale(false);$("openOperations").onclick=()=>enterSale(true);$("openHistory").onclick=()=>showScreen("history");$("openReports").onclick=()=>showScreen("reports");$("goHome").onclick=()=>showScreen("home");$("goProducts").onclick=()=>showScreen(screen==="checkout"?"products":"home");
$("homeScope").onchange=()=>{if(!cart.length&&$("type").value==="venta"){$("scope").value=$("homeScope").value;lastScope=$("scope").value;saveDraft();catalog()}};
function cat(i){const p=i.split("-");return p.slice(0,Math.min(p.length,2)).join(" ")}
const families=[["paletas","Paletas","PALETA"],["minis","Minis","PALETA-MINI"],["helados","Helados","HELADO"],["bebidas","Bebidas",""],["botanas","Botanas","BOTANA"],["extras","Extras","EXTRA"],["postres","Postres y otros",""]];
function family(s){if(s.startsWith("PALETA-MINI"))return "minis";if(s.startsWith("PALETA-"))return "paletas";if(s.startsWith("HELADO-"))return "helados";if(/^(AGUA-|BEBIDA-|MALTEADA-|FLOTANTE-)/.test(s))return "bebidas";if(s.startsWith("BOTANA-"))return "botanas";if(s.startsWith("EXTRA-"))return "extras";return "postres"}
function typeName(s){return ({"PALETA AGUA":"Agua","PALETA CREMA":"Crema","PALETA SIN":"Sin azúcar","PALETA ALCOHOL":"Alcohol","PALETA MINI":"Minis","HELADO CLASICO":"Clásicos","HELADO GOURMET":"Gourmet","HELADO NIEVE":"Nieves","HELADO SIN":"Sin azúcar","MALTEADA CLASICA":"Malteadas clásicas","MALTEADA GOURMET":"Malteadas gourmet","MALTEADA SIN":"Malteadas sin azúcar","AGUA FRESCA":"Aguas frescas","BOTANA DORILOCOS":"Dorilocos","BOTANA PLATANITOS":"Platanitos"})[s]||s.toLowerCase().replace(/^./,c=>c.toUpperCase())}
function displayName(p){return String(p.descripcion||p.item).replace(/^(PALETA\s+(?:MINI\s+)?(?:AGUA|CREMA|ALCOHOL|SIN\s+AZUCAR)?\s*|BOTANA\s+|BEBIDA\s+|EXTRA\s+|POSTRE\s+)/i,"").trim()||p.descripcion||p.item}

async function catalog(preserve=false){
 const request=++loading;if(!preserve){$("products").textContent="Cargando catálogo…";menu=[];}
 try{const r=await fetch(($("scope").value==="mercado"?"menu_mercado.json":"menu.json")+"?t="+Date.now(),{cache:"no-store"});if(!r.ok)throw Error();const m=await r.json();if(request!==loading)return;const seen=new Set();const next=m.filter(x=>x.item&&Number.isFinite(Number(x.precio))&&!seen.has(x.item)&&seen.add(x.item));const changed=JSON.stringify(next)!==JSON.stringify(menu);menu=next;if(!preserve){category="";subcat="";limit=60}if(changed||!preserve){renderCatalog();if(screen==="checkout"||screen==="operations")renderCart()}}catch{if(request===loading&&!preserve)$("products").textContent="No se pudo cargar el catálogo. Recarga la página."}
}
function renderCatalog(){
 const base=menu.filter(x=>(!["venta","correccion"].includes($("type").value)||String(x.activo)!=="0")&&(!["produccion","abasto","ajuste"].includes($("type").value)||String(x.control_stock)!=="0"));
 const chips=$("categories");chips.replaceChildren();
 for(const [c,label] of [["","Todos"],...families.filter(f=>base.some(x=>family(x.item)===f[0]))]){const b=button(label,()=>{category=c;subcat="";$("search").value="";limit=60;renderCatalog()},c===category?"active":"");b.setAttribute("aria-pressed",String(c===category));chips.append(b)}
 const branch=base.filter(x=>!category||family(x.item)===category),types=[...new Set(branch.map(x=>cat(x.item)))].sort((a,b)=>typeName(a).localeCompare(typeName(b),"es"));
 $("subcatLabel").hidden=!category||types.length<2;const select=$("subcat");select.replaceChildren(new Option("Todos los tipos",""));for(const t of types)select.append(new Option(typeName(t),t));if(!types.includes(subcat))subcat="";select.value=subcat;
 const term=normal($("search").value).split(/\s+/).filter(Boolean);
 const list=branch.filter(x=>(!subcat||cat(x.item)===subcat)&&term.every(t=>normal(x.item+" "+x.descripcion).includes(t))).sort((a,b)=>families.findIndex(f=>f[0]===family(a.item))-families.findIndex(f=>f[0]===family(b.item))||cat(a.item).localeCompare(cat(b.item),"es")||displayName(a).localeCompare(displayName(b),"es"));
 $("catalogCount").textContent=list.length+" productos";$("products").replaceChildren();
 let previous="";
 for(const p of list.slice(0,limit)){const group=family(p.item)+":"+cat(p.item);if(group!==previous){const heading=node("h3",typeName(cat(p.item)),"product-group");$("products").append(heading);previous=group}
 const b=button(null,()=>add(p),"product");const count=cart.filter(x=>x.item===p.item).reduce((n,x)=>n+x.cantidad,0);const top=node("div",null,"product-name");top.append(node("strong",displayName(p)),node("span",count?String(count):"+","add-dot"));const bottom=node("div",null,"product-meta");if(paymentType())bottom.append(node("b",money(Number(p.precio))));if(String(p.control_stock)!=="0")bottom.append(node("small",p.stock+" disp."));else if(!paymentType())bottom.append(node("small","Sin control"));b.append(top,bottom);b.dataset.sku=p.item;b.setAttribute("aria-label",(p.descripcion||p.item)+(paymentType()?" "+money(Number(p.precio)):"")+(count?", "+count+" en ticket":""));$("products").append(b)}
 if(!list.length)$("products").append(node("p","Sin coincidencias","hint"));
 $("more").hidden=list.length<=limit;
}
$("subcat").onchange=()=>{subcat=$("subcat").value;$("search").value="";limit=60;renderCatalog()};
function add(p){if(["venta","correccion"].includes($("type").value)&&String(p.activo)==="0")return;if($("type").value==="ajuste"){$("sku").value=p.item;saveDraft();$("value").focus();return}
 if($("type").value==="cancelacion")return;
 const price=paymentType()?Number(p.precio):0;
 $("saleStatus").textContent="";
 let x=cart.find(x=>x.item===p.item&&x.precio===price&&!x.extra&&!x.promoTag);if(x)x.cantidad++;else cart.push({item:p.item,descripcion:p.descripcion||p.item,cantidad:1,precio:price});renderCart();saveDraft();updateProductCounts()}
function updateProductCounts(){document.querySelectorAll("[data-sku]").forEach(b=>{const n=cart.filter(x=>x.item===b.dataset.sku).reduce((sum,x)=>sum+x.cantidad,0);b.querySelector(".add-dot").textContent=n||"+"})}
function restoreInvalidPromos(){
 for(const tag of ["water","sugar","mini"]){const group=cart.filter(x=>x.promoTag===tag),n=group.reduce((sum,x)=>sum+x.cantidad,0);const need=tag==="sugar"?4:5;if(group.length&&n!==need){for(const x of group){x.precio=x.promoOriginal;delete x.promoOriginal;delete x.promoTag;}$("message").textContent="Se quitó una promoción porque cambió la cantidad de piezas.";}}
}
// Attached extras are persisted in the draft and posted as their own catalogue SKU.
const paletaExtraSkus=["EXTRA-COBERTURA-CHOCOLATE","EXTRA-COBERTURA-CON-TOPPING"];
const creamMiniSku="PALETA-MINI-MINI-CREMA", chocolateCoverageSku="EXTRA-COBERTURA-CHOCOLATE";
function extraPrice(x,p){return x.item===creamMiniSku&&p.item===chocolateCoverageSku&&$("scope").value==="normal"&&$("type").value==="venta"?5:Number(p.precio)}
function miniCoveredPromo(){if($("type").value!=="venta"||$("scope").value!=="normal")return;const mini=menu.find(p=>p.item===creamMiniSku&&String(p.activo)!=="0"),cover=availableExtras().find(p=>p.item===chocolateCoverageSku);if(!mini||!cover){$("message").textContent="Mini crema o cobertura no disponible.";return}const index=cart.findIndex(x=>x.item===creamMiniSku&&x.promoTag!=="miniCovered"&&(!x.extra||x.extra.item===chocolateCoverageSku));if(index<0){$("message").textContent="Agrega una mini crema sin topping al carrito; luego toca la promoción.";return}const x=cart[index],base=Math.min(13,Math.max(0,Number(mini.precio))),piece={...x,cantidad:1,precio:base,promoOriginal:Number(mini.precio),promoTag:"miniCovered",extra:{item:cover.item,descripcion:cover.descripcion,precio:Math.round((13-base)*100)/100}};if(x.cantidad>1){x.cantidad--;cart.splice(index+1,0,piece)}else cart[index]=piece;renderCart();saveDraft();$("message").textContent="Promo aplicada a 1 mini crema cubierta · $13. Puedes repetir para otra pieza."}
function clearMiniCovered(x){if(x.promoTag!=="miniCovered")return;x.precio=x.promoOriginal;delete x.promoOriginal;delete x.promoTag;if((x.extra||{}).item===chocolateCoverageSku)x.extra={...x.extra,precio:5}}
function iceCreamPortion(x){return /^HELADO-(CLASICO|GOURMET|NIEVE|SIN-AZUCAR)-(SENCILLO|DOBLE)$/.test(x.item)}
function extrasFor(x){
 const choices=availableExtras();
 return iceCreamPortion(x)?choices.filter(p=>p.item===chocolateCoverageSku||p.item==="EXTRA-COBERTURA-CON-TOPPING"):choices;
}
function eligibleExtra(x){return $("scope").value==="normal"&&paymentType()&&(x.item.startsWith("PALETA-")||iceCreamPortion(x))&&!/PERRO/.test(x.item)}
function availableExtras(){return paletaExtraSkus.map(s=>menu.find(p=>p.item===s)).filter(p=>p&&String(p.activo)!=="0")}
// 3x2 en medios: el precio de catálogo del carrito no se modifica.
const halfScopes=new Set(["normal"]);
function halfOfferEnabled(){return $("type").value==="venta"&&halfScopes.has($("scope").value)}
function halfOffer(){
 const free=new Map();let count=0,discount=0;if(!halfOfferEnabled())return {free,count,discount};
 const eligible=cart.map((row,index)=>({row,index,price:cents(row.precio)})).filter(({row,price})=>/^HELADO-.*-MEDIO-LITRO$/.test(row.item)&&price>0&&Number.isSafeInteger(row.cantidad)&&row.cantidad>0);
 count=eligible.reduce((n,{row})=>n+row.cantidad,0);
 let remaining=Math.floor(count/3);
 eligible.sort((a,b)=>a.price-b.price||a.index-b.index);
 for(const {row,index,price} of eligible){if(!remaining)break;const qty=Math.min(remaining,row.cantidad);free.set(index,qty);discount+=qty*price;remaining-=qty}
 return {free,count,discount};
}
function ticketCents(){return cart.reduce((total,x)=>total+(cents(x.precio)+(x.extra?cents(x.extra.precio):0))*x.cantidad,0)-halfOffer().discount}
function showHalfOffer(offer){const enabled=halfOfferEnabled();$("halfOfferCatalog").hidden=!enabled;$("halfOfferInfo").hidden=!enabled;if(!enabled)return;
 const gifts=Math.floor(offer.count/3),missing=3-offer.count%3;
 $("halfOfferCatalog").textContent="3×2 en medios litros · se cobran los dos más caros";
 $("halfOfferInfo").textContent=gifts?"3×2 medios litros: "+gifts+" "+(gifts===1?"medio gratis":"medios gratis")+" · Ahorras "+money(offer.discount/100):offer.count?"3×2 en medios litros: agrega "+missing+" "+(missing===1?"medio más":"medios más")+" para activar la promoción.":"3×2 en medios litros: agrega tres y se cobran los dos más caros.";
}
function changeExtra(index,sku){const x=cart[index];if(!x||!eligibleExtra(x))return;const product=sku?extrasFor(x).find(p=>p.item===sku):null;if(sku&&!product){$("message").textContent="Este extra no está disponible en la sucursal.";return}if(((x.extra||{}).item||"")===sku)return;
 const piece={...x,cantidad:1};clearMiniCovered(piece);if(product)piece.extra={item:product.item,descripcion:product.descripcion,precio:extraPrice(piece,product)};else delete piece.extra;
 if(x.cantidad>1){x.cantidad--;cart.splice(index+1,0,piece)}else cart[index]=piece;
 // Consolidate identical configurations without changing promotion eligibility.
 const same=(a,b)=>a.item===b.item&&a.precio===b.precio&&a.promoTag===b.promoTag&&a.promoOriginal===b.promoOriginal&&((a.extra||{}).item||"")===((b.extra||{}).item||"")&&(a.extra||{}).precio===(b.extra||{}).precio;
 const merged=[];for(const row of cart){const old=merged.find(r=>same(r,row));if(old)old.cantidad+=row.cantidad;else merged.push(row)}cart=merged;renderCart();saveDraft();
}
function extraControl(x,i){const wrap=node("div",null,"extra-control"),choices=extrasFor(x);if(!choices.length&&!x.extra){wrap.append(node("small",menu.length?"Sin coberturas en esta sucursal":"Cargando extras…"));return wrap}
 const label=node("label",x.cantidad>1?"Cambiar extra de 1 pieza":iceCreamPortion(x)?"Cobertura del helado":"Extra de esta paleta"),select=node("select");select.setAttribute("aria-label","Extra de "+(x.descripcion||x.item));select.append(new Option("Sin extra",""));
 for(const p of choices)select.append(new Option(p.descripcion.replace(/^EXTRA\s+/i,"")+" +"+money(x.promoTag==="miniCovered"&&p.item===chocolateCoverageSku?x.extra.precio:extraPrice(x,p)),p.item));
 if(x.extra&&!choices.some(p=>p.item===x.extra.item))select.append(new Option(x.extra.descripcion+" +"+money(x.extra.precio),x.extra.item));
 select.value=(x.extra||{}).item||"";select.onchange=()=>changeExtra(i,select.value);label.append(select);wrap.append(label);
 if(x.promoTag==="miniCovered"){wrap.append(node("span","Promo mini crema cubierta · $13 por pieza","extra-selected"));wrap.append(button("Quitar promoción",()=>{clearMiniCovered(x);renderCart();saveDraft()},"subtle"));}
 if(x.extra)wrap.append(node("span",(x.cantidad>1?x.cantidad+" × ":"")+x.extra.descripcion.replace(/^EXTRA\s+/i,"")+" · +"+money(x.extra.precio*x.cantidad),"extra-selected"));
 return wrap}
function renderCart(){
 restoreInvalidPromos();
 const offer=halfOffer();showHalfOffer(offer);
 const box=$("cart");box.replaceChildren();
 if(!cart.length&&!["ajuste","cancelacion"].includes($("type").value))box.append(node("p","Selecciona productos para comenzar.","hint"));
 cart.forEach((x,i)=>{const line=node("div",null,"line"),details=node("div"),controls=node("div",null,"quantity");
 details.append(node("strong",x.descripcion||x.item),node("small",x.item));
 if(paymentType()){const l=node("label","Precio unitario");const input=node("input");input.type="number";input.min="0";input.step=".01";input.inputMode="decimal";input.value=x.precio;input.className="price-input";input.onchange=()=>{if(input.value===""||!Number.isFinite(Number(input.value))||Number(input.value)<0){input.value=x.precio;return}clearMiniCovered(x);delete x.promoOriginal;delete x.promoTag;x.precio=cents(input.value)/100;renderCart();saveDraft()};l.append(input);details.append(l);if(eligibleExtra(x))details.append(extraControl(x,i));const free=offer.free.get(i)||0;if(free)details.append(node("span",free+" "+(free===1?"medio gratis":"medios gratis")+" · 3×2","extra-selected"));details.append(node("div",money(((cents(x.precio)+(x.extra?cents(x.extra.precio):0))*x.cantidad-free*cents(x.precio))/100),"line-subtotal"))}
 controls.append(button("−",()=>{if(--x.cantidad===0)cart.splice(i,1);renderCart();saveDraft()}),node("b",x.cantidad),button("+",()=>{x.cantidad++;renderCart();saveDraft()}));line.append(details,controls);box.append(line)});
 $("units").textContent=cart.reduce((s,x)=>s+x.cantidad,0)+" piezas";
 $("total").textContent=paymentType()?money(ticketCents()/100):"—";
 $("barUnits").textContent=$("units").textContent;$("barTotal").textContent=$("total").textContent;if($("emptyCart"))$("emptyCart").hidden=!cart.length;$("jumpCart").disabled=!cart.length||busy;$("jumpCart").textContent="Cobrar →";updateProductCounts();updateChange();
}
function applyPromo(matches,pack,unit,tag){const eligible=cart.filter(x=>matches(x.item));const count=eligible.reduce((n,x)=>n+x.cantidad,0);if(count!==pack){$("message").textContent="La promoción exige exactamente "+pack+" piezas elegibles en el ticket.";return}for(const x of eligible){if(!x.promoTag)x.promoOriginal=x.precio;x.promoTag=tag;x.precio=unit;}renderCart();saveDraft();$("message").textContent="Promoción aplicada a "+pack+" piezas; se descuenta cada sabor individualmente."}
$("promoWater").onclick=()=>applyPromo(s=>s.startsWith("PALETA-AGUA-")&&!s.includes("PREMIUM")&&!s.includes("CHAMOY")&&!s.includes("FRUTOS-ROJOS"),5,20,"water");
const sugarWater=new Set(["FRESA","FRESA-CHAMOY","GROSELLA","GUANABANA","LIMON","LIMON-CHAMOY","LIMON-MENTA","MANGO"]);
$("promoSugar").onclick=()=>applyPromo(s=>s.startsWith("PALETA-SIN-AZUCAR-")&&sugarWater.has(s.slice("PALETA-SIN-AZUCAR-".length)),4,37.5,"sugar");
$("promoMini").onclick=()=>applyPromo(s=>s==="PALETA-MINI-MINI-AGUA",5,6,"mini");
$("promoMiniCovered").onclick=miniCoveredPromo;
function setup(){const t=$("type").value;$("promos").hidden=t!=="venta"||$("scope").value!=="normal";$("ticketTitle").textContent=labels[t];$("paymentLabel").hidden=!paymentType();$("refFields").hidden=!["correccion","cancelacion"].includes(t);$("adjustFields").hidden=t!=="ajuste";$("catalog").hidden=t==="cancelacion"||screen==="checkout";$("notesLabel").firstChild.textContent=["ajuste","cancelacion"].includes(t)?"Motivo obligatorio":t==="correccion"?"Nota opcional":"Notas";$("submit").textContent=t==="venta"?"Confirmar cobro":"Enviar movimiento";renderCart();renderCatalog()}
function resetDraft(){$("receivedCash").value="";draftId=newTxnId();cart=[];$("notes").value="";$("sku").value="";$("value").value="";$("ref").value="";$("fecha").value=dateToday();renderCart();saveDraft()}
$("clear").onclick=()=>{if(busy)return;if(!cart.length||confirm("¿Vaciar el carrito completo?")){resetDraft();$("search").value="";limit=60;renderCatalog()}};
if($("emptyCart"))$("emptyCart").onclick=()=>$("clear").click();
for(const id of ["fecha","payment","notes","ref","sku","mode","value"])$(id).addEventListener("change",saveDraft);
let lastType,lastScope;
function changeContext(){if(cart.length&&!confirm("Cambiar de sucursal o movimiento vaciará el ticket. ¿Continuar?")){$("type").value=lastType;$("scope").value=lastScope;return}cart=[];$("sku").value="";$("ref").value="";lastType=$("type").value;lastScope=$("scope").value;subcat="";setup();saveDraft();catalog()}
$("scope").onchange=changeContext;$("type").onchange=changeContext;$("search").oninput=()=>{limit=60;renderCatalog()};$("more").onclick=()=>{limit+=60;renderCatalog()};
function payload(){const d=draft(),t=d.type,p={version:2,client_txn_id:draftId,type:t,scope:d.scope,fecha:d.fecha,notas:d.notas.trim()};
 if(!p.fecha)throw Error("Selecciona fecha");
 if(t==="venta"&&d.metodo_pago==="efectivo"&&$("receivedCash").value!==""&&cents($("receivedCash").value)<ticketCents())throw Error("El efectivo recibido es menor al total.");
 if(["ajuste","cancelacion"].includes(t)&&!p.notas)throw Error("Escribe el motivo");
 if(["correccion","cancelacion"].includes(t)){if(!/^\d+$/.test(d.ref))throw Error("Escribe el número de issue original");p.issue_ref=d.ref;
  if(t==="correccion"&&!p.notas)p.notas="Corrección de venta · folio "+d.ref+" (nota automática)";
 }
 if(t==="ajuste"){if(!d.sku||d.value===""||!Number.isSafeInteger(Number(d.value)))throw Error("Selecciona producto y cantidad entera");Object.assign(p,{sku:d.sku,modo:d.mode,valor:Number(d.value)})}
 else if(t!=="cancelacion"){if(!cart.length)throw Error("Agrega productos");const lines=[],offer=halfOffer();for(const [i,x] of cart.entries()){const free=offer.free.get(i)||0,paid=x.cantidad-free;if(paid)lines.push({item:x.item,cantidad:paid,...(paymentType()?{precio:x.precio}:{})});if(free)lines.push({item:x.item,cantidad:free,precio:0});if(paymentType()&&x.extra)lines.push({item:x.extra.item,cantidad:x.cantidad,precio:x.extra.precio})}const merged=new Map();for(const x of lines){const key=JSON.stringify([x.item,x.precio]);const prev=merged.get(key);if(prev)prev.cantidad+=x.cantidad;else merged.set(key,x)}p.items=[...merged.values()]}
 if(paymentType())p.metodo_pago=d.metodo_pago;
 if(t==="abasto"&&d.scope!=="normal")throw Error("El abasto parte de Paletería Retoño");
 return p}
function updateCount(){$("pendingCount").textContent=outbox.filter(x=>!["confirmado","rechazado"].includes(x.status)).length||""}
function persist(){const current=read(keyName,[]);for(const r of current){const local=outbox.find(x=>x.payload.client_txn_id===r.payload.client_txn_id);if(!local)outbox.push(r);else if(terminal(r.status)&&!terminal(local.status))Object.assign(local,r);else if(r.issue&&!local.issue&&!terminal(local.status))Object.assign(local,r);}save(keyName,outbox);updateCount();renderReceipts()}
let sending=new Set();
async function send(rec){if(sending.has(rec.payload.client_txn_id)||terminal(rec.status)||rec.issue)return;const old=read(keyName,[]).find(x=>x.payload.client_txn_id===rec.payload.client_txn_id);if(old&&(old.issue||terminal(old.status))){Object.assign(rec,old);persist();refresh();return}const retry=rec.status!=="por enviar";sending.add(rec.payload.client_txn_id);rec.status="enviando";persist();
 try{if(retry){const status=await api({action:"status",client_txn_id:rec.payload.client_txn_id,expected:rec.payload}).catch(()=>null);if(status&&terminal(status.status)){Object.assign(rec,{status:status.status,issue:status.issue,detail:status.detail||"Aplicado y verificado",total:status.total});catalog(true);return}}const r=await api(rec.payload);if(!r.ok||!r.number)throw Error("No se recibió folio de GitHub");rec.issue=r.number;rec.status="pendiente";rec.detail="Recibido. Confirmación automática en proceso."}
 catch(e){rec.status="sin confirmar";rec.detail=e.message;$("connection").textContent="Sin confirmar"}finally{sending.delete(rec.payload.client_txn_id);persist();refresh()}}
function homeReceipt(rec){
 const el=$("homeReceipt")||node("p",null,"hint");
 el.id="homeReceipt";el.setAttribute("role","status");
 if(!el.parentNode)$("resumeHint").after(el);
 el.textContent="Última venta"+(rec.issue?" #"+rec.issue:"")+" · "+(rec.status==="confirmado"?"Confirmada":rec.status==="rechazado"?"Rechazada · "+rec.detail:"Recibida, pendiente de confirmación");
}
$("submit").onclick=async()=>{let submitted;if(busy)return;if(!auth()){requestKey();return}if(!storageOK){$("message").textContent="No se puede guardar el folio localmente.";return}
 try{const p=payload();const existing=read(keyName,[]).find(r=>r.payload.client_txn_id===p.client_txn_id);if(existing){throw Error("Este ticket ya tiene un folio guardado. Revisa Movimientos antes de continuar.");}const rec={payload:p,status:"por enviar",created:new Date().toISOString()};busy=true;$("submit").disabled=true;outbox.unshift(rec);
 if(!save(keyName,outbox)){outbox.shift();return}submitted=rec;lastSubmittedId=p.client_txn_id;resetDraft();persist();$("message").textContent="Enviando movimiento…";await send(rec);$("message").textContent=rec.status==="confirmado"?"✓ Movimiento confirmado.":rec.status==="rechazado"?"Rechazado: "+rec.detail:rec.status==="pendiente"?"Recibido. Se confirma automáticamente; puedes continuar.":"Envío sin confirmar. Consulta Movimientos antes de reintentar."}
 catch(e){$("message").textContent=e.message}finally{busy=false;$("submit").disabled=false;$("saleStatus").textContent=$("message").textContent;if(submitted&&screen==="checkout"&&!cart.length){
 if(submitted.status==="confirmado"||(submitted.status==="pendiente"&&submitted.issue)){
  $("search").value="";category="";subcat="";$("subcat").value="";limit=60;
  showScreen("home");homeReceipt(submitted);renderCatalog()
 }else showScreen("history")
}}};
function renderReceipts(){const box=$("receipts");box.replaceChildren();if(!outbox.length)box.append(node("p","Sin movimientos en este dispositivo.","hint"));
 for(const rec of outbox){const p=rec.payload,r=node("article",null,"receipt");r.append(node("b",labels[p.type]+" · "+(p.scope==="normal"?"Paletería Retoño":"Mercado")),node("span",statusLabel(rec),"status "+rec.status),node("small",(rec.issue?"Issue #"+rec.issue+" · ":"")+p.fecha+" · "+p.client_txn_id),node("small",rec.detail||""));
 if(retryable(rec))r.append(button("Reintentar mismo folio",()=>{if(!auth())requestKey();else send(rec)},"subtle"));
 if(rec.status==="confirmado"&&rec.total!=null)r.append(node("strong",money(Number(rec.total))));
 box.append(r)}}
let refreshing=false;
async function refresh(){if(refreshing||!auth())return;refreshing=true;
 try{for(const rec of outbox.filter(r=>!["confirmado","rechazado","enviando"].includes(r.status))){try{const r=await api({action:"status",client_txn_id:rec.payload.client_txn_id,expected:rec.payload});if(["confirmado","rechazado"].includes(r.status)){Object.assign(rec,{status:r.status,issue:r.issue,detail:r.detail||"Aplicado y verificado",total:r.total});persist();if(rec.payload.type==="venta"&&rec.payload.client_txn_id===lastSubmittedId)homeReceipt(rec);if(rec.payload.client_txn_id===lastSubmittedId){$("message").textContent=rec.status==="confirmado"?"✓ Movimiento confirmado.":"Movimiento rechazado: "+rec.detail;$("saleStatus").textContent=$("message").textContent;}catalog(true)}}catch(e){$("connection").textContent="Sin verificar";break}}}finally{refreshing=false}}
$("refresh").onclick=()=>{refresh();catalog(true)};setInterval(refresh,5000);setInterval(()=>{if(!document.hidden)catalog(true)},15000);window.addEventListener("online",()=>{refresh();catalog(true)});document.addEventListener("visibilitychange",()=>{if(!document.hidden){refresh();catalog(true)}});window.addEventListener("pageshow",refresh);
function loadLegacy(){const raw=args.get("data");if(!raw)return false;try{const d=JSON.parse(raw);draftId=newTxnId();$("notes").value="";$("type").value="correccion";$("scope").value=d.scope==="mercado"?"mercado":"normal";$("fecha").value=d.fecha||dateToday();$("ref").value=String(d.issue||"").split("/").pop();$("payment").value=d.metodo_pago||"efectivo";cart=(d.items||[]).map(x=>({...x,precio:Number(x.precio),cantidad:Number(x.cantidad)}));return true}catch{return false}}
$("loadOriginal").onclick=()=>{location.href="resumen_dia.html"};
$("jumpCart").onclick=()=>{if(cart.length&&!busy){$("message").textContent="";showScreen("checkout")}};
function updateChange(){const cash=$("payment").value==="efectivo"&&$("type").value==="venta";$("cashBox").hidden=!cash;const raw=$("receivedCash").value,total=ticketCents()/100;$("changeDue").textContent=raw===""?"—":Number(raw)<total?"Faltan "+money(total-Number(raw)):money(Number(raw)-total);}
$("receivedCash").oninput=updateChange;$("payment").addEventListener("change",updateChange);
outbox=read(keyName,[]);outbox.forEach(r=>{if(r.status==="enviando")r.status="sin confirmar"});const d=read(draftName,{});draftId=d.draftId||draftId;
$("fecha").value=((d.cart||[]).length||d.ref||d.sku)?d.fecha||dateToday():dateToday();$("scope").value=d.scope||"normal";$("type").value=d.type||"venta";$("payment").value=d.metodo_pago||"efectivo";$("notes").value=d.notas||"";$("ref").value=d.ref||"";$("sku").value=d.sku||"";$("mode").value=d.mode||"set";$("value").value=d.value||"";cart=d.cart||[];
if((!cart.length||!args.has("data")||confirm("¿Reemplazar el carrito actual por la venta a corregir?"))&&!loadLegacy()&&args.has("type")&&!cart.length){if(labels[args.get("type")])$("type").value=args.get("type");if(["normal","mercado"].includes(args.get("scope")))$("scope").value=args.get("scope");if(args.has("sku"))$("sku").value=args.get("sku")}
lastType=$("type").value;lastScope=$("scope").value;if(outbox.some(r=>r.payload.client_txn_id===draftId))resetDraft();setup();catalog();saveDraft();updateCount();renderReceipts();if(args.has("type")||args.has("data")){operations=$("type").value!=="venta";showScreen(operations?"operations":"products")}else showScreen("home");refresh();
// Traslado de paletas, separado del carrito de ventas.
;(()=>{
 const open=button('',start,'home-link'), title=node('div');title.append(node('strong','Pasar paletas a Mercado'),node('small','Paletería Retoño → Mercado'));
 open.append(node('span','⇄','home-icon'),title,node('span','›'));$('openOperations').before(open);
 const dialog=node('dialog'),bar=node('div'),list=node('div'),search=node('input'),message=node('p','', 'hint'),back=button('← Volver',()=>dialog.close(),'subtle'),review=button('Revisar',submit);
 dialog.style.cssText='width:min(96vw,570px);max-width:96vw;max-height:92dvh;padding:16px;border:0;border-radius:20px;color:#183849;background:#fafaf5;overflow:auto';
 bar.style.cssText='position:sticky;top:-16px;background:#fafaf5;padding:12px 0;z-index:1;display:flex;gap:8px;flex-wrap:wrap';
 search.type='search';search.placeholder='Buscar sabor o categoría';search.style.cssText='width:100%;font-size:16px;min-height:44px';review.style.flex='1';bar.append(back,review,search);dialog.append(node('h2','Paletería Retoño → Mercado'),bar,message,list);document.body.append(dialog);setupDialog(dialog);
 let rows=[],checking=false,saving=false,serial=0;
 const norm=s=>s.normalize('NFD').replace(/[\u0300-\u036f]/g,'').toLowerCase();
 const picked=()=>rows.filter(x=>x.qty>0);
 function total(){const n=picked().reduce((s,x)=>s+x.qty,0);review.disabled=!n||saving;review.textContent=(checking?'Confirmar ':'Revisar ')+n+' pzas';}
 function draw(){list.replaceChildren();search.hidden=checking;back.textContent=checking?'← Editar':'← Volver';message.textContent=checking?'Verifica las cantidades antes de confirmar.':'Elige las piezas que salen de Paletería Retoño.';
 for(const x of rows){if(checking?!x.qty:!norm(x.name).includes(norm(search.value.trim())))continue;
 const row=node('div'),label=node('div'),stock=node('small'),field=node('input');row.style.cssText='display:flex;gap:5px;align-items:center;border-bottom:1px solid #dce5e1;padding:12px 0';label.style.cssText='flex:1;min-width:0;overflow-wrap:anywhere';stock.style.cssText='display:block;font-size:12px;color:#506872';label.append(node('strong',x.name),stock);row.append(label);
 const minus=button('−',()=>change(x.qty-1),'subtle'),plus=button('+',()=>change(x.qty+1));for(const b of [minus,plus])b.style.cssText='width:44px;min-height:44px;padding:0';field.type='text';field.inputMode='numeric';field.placeholder='0';field.setAttribute('aria-label',x.name);field.style.cssText='width:48px;text-align:center;font-size:16px;padding:6px 0;min-height:44px';
 function change(q){if(!Number.isSafeInteger(q)||q<0||q>x.g){message.textContent='Cantidad inválida. Disponibles en Paletería Retoño: '+x.g;field.value=x.qty||'';return}x.qty=q;field.value=q||'';minus.disabled=!q;plus.disabled=q>=x.g;stock.textContent='Paletería Retoño '+x.g+(q?' → '+(x.g-q):'')+' · Mercado '+x.m+(q?' → '+(x.m+q):'');total()}
 field.oninput=()=>change(/^\d*$/.test(field.value)?Number(field.value):NaN);change(x.qty);if(checking)row.append(node('strong',x.qty+' pzas'));else row.append(minus,field,plus);list.append(row)}total()}
 search.oninput=draw;back.onclick=()=>{if(checking){checking=false;draw();dialog.scrollTop=0}else dialog.close()};
 async function start(){if(saving)return;if(!auth()){requestKey();return}if(read(keyName,[]).some(r=>r.payload.type==='abasto'&&!terminal(r.status))){showScreen('history');return}
 const id=++serial;dialog.showModal();list.replaceChildren();search.value='';search.hidden=true;back.textContent='← Volver';checking=false;rows=[];total();message.textContent='Cargando existencias…';try{const [g,m]=await Promise.all(['menu.json','menu_mercado.json'].map(async path=>{const r=await fetch(path+'?t='+Date.now(),{cache:'no-store'});if(!r.ok)throw Error();return r.json()}));if(id!==serial)return;
 const ok=x=>x&&String(x.control_stock)==='1'&&String(x.activo)!=='0'&&Number.isSafeInteger(Number(x.stock))&&Number(x.stock)>=0;
 for(const x of g){const dest=m.find(y=>y.item===x.item);if(!ok(x)||!ok(dest)||!(/^PALETA-(AGUA|CREMA|ALCOHOL|SIN-AZUCAR)-/.test(x.item)||x.item==='PALETAS-PERRO'))continue;rows.push({item:x.item,name:x.descripcion.replace(/^PALETA /i,'').replace(/sin az[uú]car/i,'Keto'),g:Number(x.stock),m:Number(dest.stock),qty:0})}if(!rows.length)throw Error();rows.sort((a,b)=>a.name.localeCompare(b.name,'es'));draw()}catch{message.textContent='No se pudo cargar el inventario. Cierra y vuelve a entrar.'}}
 async function submit(){if(saving||!picked().length)return;if(!checking){checking=true;draw();dialog.scrollTop=0;return}if(!auth()){dialog.close();requestKey();return}if(!storageOK){message.textContent='No se puede guardar el folio en este dispositivo.';return}
 saving=true;total();try{const rec={payload:{version:2,type:'abasto',scope:'normal',fecha:dateToday(),client_txn_id:newTxnId(),notas:'Traslado de paletas',items:picked().map(x=>({item:x.item,cantidad:x.qty}))},created:new Date().toISOString(),status:'por enviar'};outbox.unshift(rec);persist();if(!read(keyName,[]).some(r=>r.payload.client_txn_id===rec.payload.client_txn_id)){outbox.shift();message.textContent='No se guardó el folio. No se envió.';return}dialog.close();rows=[];await send(rec);showScreen('history')}finally{saving=false;total()}}
})();



