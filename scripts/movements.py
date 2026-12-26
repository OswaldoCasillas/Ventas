"""Process v2 movements as an optimistic, atomic Git transaction."""
import csv
import copy
import hashlib
import json
import os
import re
from datetime import date
from decimal import Decimal, InvalidOperation
from pathlib import Path
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
DOCS = ROOT / "docs"
FILES = {
    "normal": ("inventory.csv", "sales.csv"),
    "mercado": ("inventory_mercado.csv", "sales_mercado.csv"),
}
SALE_FIELDS = "txn_id fecha item cantidad precio_unit importe issue metodo_pago source_id descripcion status correction_ref notas".split()
INV_FIELDS = "item descripcion stock precio product_id control_stock activo".split()
MOV_FIELDS = "fecha item cantidad issue source_id descripcion".split()
TYPES = {"venta", "merma", "produccion", "abasto", "ajuste", "correccion", "cancelacion", "precio", "alta_dorilocos", "producto_alta", "producto_estado", "cierre_mercado", "cierre_mercado_historico"}

class Invalid(ValueError):
    pass

def read_csv(name):
    p = DATA / name
    if not p.exists():
        return []
    with p.open(encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))

def write_csv(path, rows, fields):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fields, extrasaction="ignore", lineterminator="\n")
        w.writeheader()
        w.writerows(rows)

def integer(value, positive=False):
    if isinstance(value, bool) or not re.fullmatch(r"-?\d+", str(value)):
        raise Invalid("Cantidad entera requerida")
    n = int(value)
    if abs(n) > 10**12 or (positive and n <= 0):
        raise Invalid("Cantidad fuera de rango")
    return n

def money(value):
    try:
        n = Decimal(str(value))
        if not n.is_finite() or not 0 <= n <= 1000000 or n != n.quantize(Decimal(".01")):
            raise Invalid("Precio inválido")
        return n.quantize(Decimal(".01"))
    except (InvalidOperation, ValueError):
        raise Invalid("Precio inválido")

def issue_number(value):
    return str(value).strip().rstrip("/").split("/")[-1]

def load_state():
    return {name: read_csv(name) for name in [
        "inventory.csv", "inventory_mercado.csv", "sales.csv", "sales_mercado.csv",
        "production.csv", "transfer_mercado.csv"]}

def process(state, p, number):
    typ, scope = p.get("type"), p.get("scope")
    initial = typ in {"inventario_inicial","inventario_real"}
    if not initial and (typ not in TYPES or scope not in FILES):
        raise Invalid("Tipo o sucursal inválida")
    try:
        if date.fromisoformat(p["fecha"]).isoformat() != p["fecha"]:
            raise ValueError()
    except (KeyError, ValueError, TypeError):
        raise Invalid("Fecha inválida")
    txn = p["client_txn_id"]
    # One-time owner-authorized opening count. The ledger prevents replays,
    # and the worker commits both branches as one atomic transaction.
    if typ == "inventario_real":
        # Exact owner-authorized reconciliation; never rewrites sales, receipts,
        # prices or activity flags. Reject if any authoritative source changed.
        if scope != "ambos" or txn != "inventario-real-20261220-85-sabores-v1" or digest(p) != "33d622a2edb8ace1c8f32a6a6f681a9eaeebaff832715c8e2bf2a95a34eeae73":
            raise Invalid("Conciliación de inventario no autorizada")
        if digest(state) != p["snapshot"]:
            raise Invalid("Cambió el inventario o hubo otros movimientos; recalcular antes de aplicar")
        requested = {v[0]: (integer(v[1]), integer(v[2])) for v in p["conteo"]}
        if len(requested) != 85 or any(min(v)<0 for v in requested.values()):
            raise Invalid("Lista de 85 sabores inválida")
        summary, changes = {}, []
        for i, branch in enumerate(("normal","mercado")):
            rows = state[FILES[branch][0]]
            skus = {r["item"] for r in rows}
            if len(skus)!=len(rows) or not requested.keys() <= skus:
                raise Invalid("Catálogo cambiado: " + branch)
            for r in rows:
                sku=r["item"]; tracked=sku in requested
                before=integer(r["stock"]); control=r.get("control_stock","1")
                after=requested[sku][i] if tracked else 0
                r["stock"]=str(after);r["control_stock"]="1" if tracked else "0"
                if before!=after or control!=r["control_stock"]:
                    changes.append({"scope":branch,"sku":sku,"antes":before,"despues":after,"control_stock":r["control_stock"]})
            summary[branch]={"productos":85,"unidades":sum(v[i] for v in requested.values())}
        if summary["normal"]["unidades"]!=2885 or summary["mercado"]["unidades"]!=134:
            raise Invalid("Totales de conciliación discrepantes")
        return {"sucursales":summary,"ajustes":changes}
    if initial:
        if (scope != "ambos" or txn != "inicio-stock-40-20261219-v1"
                or p["fecha"] != "2026-12-19" or p.get("valor") != 40
                or not str(p.get("notas", "")).strip()):
            raise Invalid("Carga inicial no autorizada")
        changes, summary = [], {}
        for branch, (inv_file, _) in FILES.items():
            rows = state[inv_file]
            if len({r["item"] for r in rows}) != len(rows):
                raise Invalid("SKU duplicado en " + branch)
            tracked_rows = [r for r in rows if str(r.get("control_stock", "1")) != "0"]
            expected = {"normal": 94, "mercado": 92}[branch]
            if len(tracked_rows) != expected:
                raise Invalid("Cambió el catálogo de " + branch + "; requiere revisión")
            for r in tracked_rows:
                before = integer(r["stock"])
                changes.append({"scope": branch, "sku": r["item"], "antes": before, "despues": 40})
                r["stock"] = "40"
            summary[branch] = {"productos": len(tracked_rows), "unidades": len(tracked_rows)*40}
        return {"stock_inicial": 40, "sucursales": summary, "ajustes": changes}
    inv_name, sale_name = FILES[scope]
    inv, sales = state[inv_name], state[sale_name]
    lookup = {r["item"]: r for r in inv}
    if len(lookup) != len(inv):
        raise Invalid("Inventario tiene SKU duplicados; requiere revisión")
    def row(sku):
        if sku not in lookup:
            raise Invalid("SKU no existe: " + str(sku))
        return lookup[sku]
    def tracked(r):
        return str(r.get("control_stock", "1")) != "0"
    def change(r, delta):
        if not tracked(r):
            return
        try:
            before = int(r["stock"])
        except (ValueError, TypeError):
            raise Invalid("Stock no entero: " + r["item"])
        after = before + delta
        if after < 0:
            raise Invalid("Stock insuficiente: " + r["item"])
        r["stock"] = str(after)
    notes = str(p.get("notas", ""))[:500]
    payment = p.get("metodo_pago")
    if typ == "cierre_mercado_historico":
        # One-time, exact owner-approved reconstruction; not exposed in public API.
        if (scope != "mercado" or txn != "cierre-mercado-20261219-reconciliado-v1"
                or digest(p) != "121dc3a115508f5112f35aff8507033dd3f82b10238c32548fb1694437efc0a5" or any(r.get("fecha") == p["fecha"] for r in sales)):
            raise Invalid("Reconstrucción no autorizada o fecha ya registrada")
        full = [r for r in inv if tracked(r) and (r["item"].startswith("PALETA-") or r["item"]=="PALETAS-PERRO") and "MINI" not in r["item"]]
        if sum(integer(r["stock"]) for r in full) != 183:
            raise Invalid("Apertura Mercado distinta de 183")
        details = copy.deepcopy(p["items"])
        for e in details:
            if e["sin_desglose"]:
                e["ventas"].append({"cantidad":e["sin_desglose"],"precio":0,"metodo_pago":"efectivo"})
        start = len(sales)
        result = process(state, dict(p,type="cierre_mercado",items=details), number)
        for r in sales[start:]:
            if r["metodo_pago"] != "merma" and money(r["importe"]) == 0:
                r["metodo_pago"] = "sin_desglose"
                r["txn_id"] = txn+"-conteo-promociones"
                r["notas"] += " · Cantidad cierta; precio y pago por sabor desconocidos."
        extra_start = len(sales)
        process(state,dict(p,type="venta",items=p["extras"],metodo_pago="efectivo",client_txn_id=txn+"-extras"),number)
        for r in sales[extra_start:]:
            r["notas"] = "Cierre Mercado · "+notes
        for i,e in enumerate(p["ingresos"]):
            name = "Promociones sin desglose de precio" if e["item"].endswith("PROMO") else "Otros ingresos sin producto identificado"
            amount=money(e["importe"])
            sales.append(dict(txn_id=txn+"-"+e["metodo_pago"],fecha=p["fecha"],item=e["item"],cantidad=0,precio_unit="0.00",importe=f"{amount:.2f}",issue=str(number),metodo_pago=e["metodo_pago"],source_id=f"client:{txn}-ingreso#{i}",descripcion=name,status="activa",correction_ref="",notas="Cierre Mercado · "+notes+" · Registro de ingreso, no representa piezas adicionales."))
        posted=sales[start:]
        if (sum(integer(r["stock"]) for r in full)!=134 or result["unidades"]!=48 or result["mermas"]!=1
                or sum(money(r["importe"]) for r in posted if r["metodo_pago"]=="efectivo")!=865
                or sum(money(r["importe"]) for r in posted if r["metodo_pago"]=="tarjeta")!=360):
            raise Invalid("Conciliación no cuadra con cierre confirmado")
        return {"total":"1225.00","unidades":48,"mermas":1,"minis":7,"dorilocos":3,"gastos_efectivo":"175.00","efectivo_bruto":"865.00","efectivo_neto":"690.00","tarjeta":"360.00","sin_desglose":30}
    if typ == "cierre_mercado":
        if scope != "mercado" or not notes.strip():
            raise Invalid("Cierre de Mercado: motivo obligatorio")
        items = p.get("items")
        if not isinstance(items, list) or not 1 <= len(items) <= 200:
            raise Invalid("No hay diferencias que registrar")
        seen, prepared, total, units, waste = set(), [], Decimal("0"), 0, 0
        for entry in items:
            if not isinstance(entry, dict):
                raise Invalid("Renglón inválido")
            sku = entry.get("item")
            if not isinstance(sku, str) or sku in seen:
                raise Invalid("SKU repetido o inválido")
            seen.add(sku)
            r = row(sku)
            if not tracked(r) or not (sku.startswith("PALETA-") or sku == "PALETAS-PERRO") or "MINI" in sku:
                raise Invalid("Solo paletas grandes con control de stock")
            before, after, lost = (integer(entry.get(k)) for k in ("stock_anterior", "stock_final", "merma"))
            if before != integer(r["stock"]):
                raise Invalid("Cambió inventario de " + sku + "; recarga y reconcilia")
            if not 0 <= after <= before or not 0 <= lost <= before-after:
                raise Invalid("Conteo o merma inválida en " + sku)
            allocations = entry.get("ventas")
            if not isinstance(allocations, list) or len(allocations)>40:
                raise Invalid("Desglose inválido")
            sold = 0
            for v in allocations:
                if not isinstance(v, dict) or v.get("metodo_pago") not in {"efectivo","tarjeta","transferencia"}:
                    raise Invalid("Método inválido")
                qty, price = integer(v.get("cantidad"), True), money(v.get("precio"))
                sold += qty
                total += price * qty
                prepared.append((r, qty, price, v["metodo_pago"]))
            if sold + lost != before-after:
                raise Invalid("Las ventas y mermas no cuadran con el conteo de " + sku)
            if lost:
                prepared.append((r,lost,Decimal("0"),"merma"))
            units += sold
            waste += lost
        if not prepared:
            raise Invalid("No hay diferencias de inventario")
        for i,(r,qty,price,method) in enumerate(prepared):
            change(r,-qty)
            sales.append(dict(txn_id=txn+"-"+method,fecha=p["fecha"],item=r["item"],cantidad=qty,precio_unit=f"{price:.2f}",importe=f"{price*qty:.2f}",issue=str(number),metodo_pago=method,source_id=f"client:{txn}#{i}",descripcion=r.get("descripcion",r["item"]),status="activa",correction_ref="",notas="Cierre Mercado · "+notes))
        return {"total":f"{total:.2f}", "unidades":units, "mermas":waste}
    original = []
    if typ in {"correccion", "cancelacion"}:
        ref = issue_number(p.get("issue_ref", ""))
        if not ref.isdigit() or not notes.strip():
            raise Invalid("Folio original y motivo obligatorios")
        original = [r for r in sales if issue_number(r.get("issue", "")) == ref and r.get("status", "") in ("", "activa")]
        if not original:
            raise Invalid("Venta original no encontrada o ya revertida")
        if any(str(r.get("notas","")).startswith("Cierre Mercado · ") for r in original):
            raise Invalid("El cierre agrupado requiere conciliación de inventario; no se corrige como ticket individual")
        if any(r.get("metodo_pago") == "merma" for r in original):
            raise Invalid("No se puede corregir una merma como venta")
        for r in original:
            change(row(r["item"]), integer(r["cantidad"], True))
            r["status"] = "cancelada" if typ == "cancelacion" else "corregida"
            r["correction_ref"] = str(number)
        p = dict(p, fecha=original[0]["fecha"])
        if typ == "cancelacion":
            return {"total": "0.00", "unidades": 0}
    if typ == "alta_dorilocos":
        # One-time owner-requested catalogue addition; never touches sales or stock.
        if (scope != "mercado" or txn != "alta-dorilocos-mercado-20261219-v1"
                or p.get("sku") != "BOTANA-DORILOCOS" or p.get("precio") != 60 or not notes.strip()):
            raise Invalid("Alta de catálogo no autorizada")
        sku = "BOTANA-DORILOCOS"
        if sku in lookup:
            r = row(sku)
            if tracked(r):
                raise Invalid("Dorilocos no debe controlar existencias")
            before = r["precio"]
            r["precio"] = "60.00"
        else:
            source = next((r for r in state["inventory.csv"] if r["item"] == sku), None)
            if source is None or tracked(source):
                raise Invalid("Dorilocos General no disponible o tiene control de existencias")
            r = dict(source, stock="0", precio="60.00", control_stock="0")
            inv.append(r)
            before = None
        return {"sku": sku, "precio_anterior": before, "precio": "60.00"}
    if typ == "producto_alta":
        sku, name = p.get("sku"), p.get("descripcion")
        control, stock = p.get("control_stock"), integer(p.get("stock"))
        if (not isinstance(sku, str) or not re.fullmatch(r"[A-Z0-9_-]{1,120}", sku)
                or not isinstance(name, str) or not name.strip() or len(name) > 100
                or type(control) is not bool or stock < 0 or (not control and stock)
                or not notes.strip()):
            raise Invalid("Datos de producto inválidos")
        if sku in lookup or any(r["descripcion"].strip().casefold() == name.strip().casefold() for r in inv):
            raise Invalid("Ya existe un producto con este nombre o SKU; búscalo para editar o reactivar.")
        price = money(p.get("precio"))
        inv.append(dict(item=sku, descripcion=name.strip(), stock=str(stock), precio=f"{price:.2f}",
                        product_id=hashlib.sha256(sku.encode()).hexdigest()[:12].upper(),
                        control_stock="1" if control else "0", activo="1"))
        return {"sku": sku, "precio": f"{price:.2f}", "stock": stock, "activo": True}
    if typ == "producto_estado":
        r = row(p.get("sku"))
        before = r.get("activo", "1") != "0"
        target, expected = p.get("activo"), p.get("activo_anterior")
        if type(target) is not bool or type(expected) is not bool or not notes.strip():
            raise Invalid("Estado inválido")
        if before != expected and before != target:
            raise Invalid("El estado del producto cambió. Recarga el catálogo.")
        r["activo"] = "1" if target else "0"
        return {"sku": r["item"], "activo": target}
    if typ == "precio":
        if not notes.strip():
            raise Invalid("Motivo obligatorio")
        r = row(p.get("sku"))
        previous = money(r["precio"])
        expected = money(p.get("precio_anterior"))
        value = money(p.get("precio"))
        if previous != expected and previous != value:
            raise Invalid("El precio cambió mientras editabas. Recarga y vuelve a verificar.")
        r["precio"] = f"{value:.2f}"
        return {"sku": r["item"], "precio_anterior": f"{previous:.2f}", "precio": r["precio"]}
    if typ == "ajuste":
        if not notes.strip():
            raise Invalid("Motivo obligatorio")
        r = row(p.get("sku"))
        if not tracked(r):
            raise Invalid("Este SKU no tiene control de stock")
        before = integer(r["stock"])
        valor = integer(p.get("valor"))
        if p.get("modo") == "set":
            if valor < 0:
                raise Invalid("Stock final negativo")
            r["stock"] = str(valor)
        elif p.get("modo") == "delta":
            change(r, valor)
        else:
            raise Invalid("Modo inválido")
        return {"stock": r["stock"], "sku": r["item"], "antes": before, "despues": integer(r["stock"])}
    items = p.get("items")
    if not isinstance(items, list) or not 1 <= len(items) <= 200:
        raise Invalid("Agrega productos")
    if typ in {"venta", "correccion"} and payment not in {"efectivo", "tarjeta", "transferencia"}:
        raise Invalid("Método de pago inválido")
    if typ == "abasto" and scope != "normal":
        raise Invalid("El abasto sale del inventario general")
    total, units = Decimal("0"), 0
    for i, item in enumerate(items):
        if not isinstance(item, dict):
            raise Invalid("Producto inválido")
        sku = item.get("item")
        r = row(sku)
        if typ == "venta" and r.get("activo", "1") == "0":
            raise Invalid("Producto retirado del catálogo: " + sku)
        qty = integer(item.get("cantidad"), True)
        units += qty
        base = dict(fecha=p["fecha"], item=sku, cantidad=qty, issue=str(number), source_id=f"client:{txn}#{i}", descripcion=r.get("descripcion", sku))
        if typ in {"venta", "merma", "correccion"}:
            price = Decimal("0") if typ == "merma" else money(item.get("precio"))
            change(r, -qty)
            total += price * qty
            sales.append(dict(base, txn_id=txn, precio_unit=str(price), importe=f"{price*qty:.2f}", metodo_pago="merma" if typ == "merma" else payment, status="activa", correction_ref=str(p.get("issue_ref", "")), notas=notes))
        elif typ == "produccion":
            if not tracked(r):
                raise Invalid("Este SKU no tiene control de stock")
            change(r, qty)
            state["production.csv"].append(base)
        elif typ == "abasto":
            dst = next((x for x in state["inventory_mercado.csv"] if x["item"] == sku), None)
            if dst is None:
                raise Invalid("SKU no existe en Mercado: " + sku)
            if not tracked(r) or not tracked(dst):
                raise Invalid("El traslado requiere stock controlado en ambas sucursales")
            change(r, -qty)
            change(dst, qty)
            state["transfer_mercado.csv"].append(base)
    return {"total": f"{total:.2f}", "unidades": units}

def api(path, method="GET", body=None):
    req = Request("https://api.github.com/repos/" + os.environ["GITHUB_REPOSITORY"] + path,
                  data=json.dumps(body).encode() if body is not None else None,
                  headers={"Authorization":"Bearer "+os.environ["GITHUB_TOKEN"], "Accept":"application/vnd.github+json", "User-Agent":"nicecream-movements"}, method=method)
    with urlopen(req, timeout=25) as res:
        return json.load(res)

def open_issues():
    for page in range(1, 1001):
        batch = api(f"/issues?state=open&sort=created&direction=asc&per_page=100&page={page}")
        yield from (i for i in batch if not i.get("pull_request"))
        if len(batch) < 100:
            return
    raise RuntimeError("Límite de paginación alcanzado")

def receipts():
    f = DOCS / "movimientos.json"
    return json.loads(f.read_text()) if f.exists() else {}

def candidates():
    for issue in open_issues():
        if issue.get("user", {}).get("login") != os.environ.get("POS_ISSUE_AUTHOR", "OswaldoCasillas"):
            continue
        try:
            p = json.loads(issue.get("body") or "")
        except (ValueError, TypeError):
            continue
        if not isinstance(p, dict) or p.get("version") != 2:
            continue
        txn = p.get("client_txn_id")
        if not isinstance(txn, str) or not re.fullmatch(r"[a-zA-Z0-9_-]{16,120}", txn):
            continue
        yield issue, p

def digest(p):
    return hashlib.sha256(json.dumps(p, sort_keys=True, ensure_ascii=False).encode()).hexdigest()

def run():
    state, ledger = load_state(), receipts()
    changed = False
    for issue, p in candidates():
        n = issue["number"]
        txn = p["client_txn_id"]
        if txn in ledger:
            continue
        # Copy explicitly: rejected multi-item movements leave NO partial mutation.
        proposed = copy.deepcopy(state)
        receipt = {"issue": n, "type": p.get("type"), "scope": p.get("scope"), "fecha": p.get("fecha"), "hash": digest(p), "payload": p}
        try:
            details = process(proposed, p, n)
        except Invalid as e:
            receipt.update(status="rechazado", detail=str(e))
        else:
            state = proposed
            receipt.update(status="confirmado", **details)
        ledger[txn] = receipt
        receipt_dir = DOCS / "recibos"
        receipt_dir.mkdir(exist_ok=True)
        (receipt_dir / (txn + ".json")).write_text(json.dumps(receipt, ensure_ascii=False)+"\n")
        changed = True

    # Conciliación única. Los recibos originales se conservan. No se toca stock:
    # los folios duplicados corresponden a artículos sin conteo.
    sales = state["sales.csv"]
    batch = [r for r in sales if r["issue"] in ['568', '569', '570', '571', '575', '576', '577', '578', '579', '580', '581', '582', '591']]
    if hashlib.sha256(json.dumps(batch,sort_keys=True).encode()).hexdigest() == "472b1eecbaadb5f70a3819245cf1507b5190d9c25162098436704b14a81b8f55":
        links = {'575': '568', '576': '570', '577': '571', '569': '570'}
        tracked = {r["item"] for r in state["inventory.csv"] if r.get("control_stock") != "0"}
        if not any(r["item"] in tracked and r["issue"] in links for r in batch):
            for row in batch:
                num = int(row["issue"])
                if num == 591:
                    row.update(metodo_pago="efectivo",notas="Conciliación efectivo 25 dic")
                if row["issue"] in links:
                    row.update(status="cancelada",correction_ref=links[row["issue"]],notas="Recaptura duplicada")
                elif 578 <= num <= 582:
                    row.update(fecha="2026-12-24",notas="Conciliación de captura del 25")
                    if num == 578 and row["item"] == "PALETA-CREMA-MAMEY":
                        row.update(precio_unit="30.00",importe="30.00",notas="Ajuste de ticket -5")
                    if num == 579 and row["item"] == "HELADO-GOURMET-MEDIO-LITRO":
                        row.update(precio_unit="105.00",importe="105.00",notas="Ajuste de ticket +5")
                    if num == 582:
                        row.update(metodo_pago="efectivo")
            write_csv(DATA / "sales.csv",sales,SALE_FIELDS)
    if not changed:
        return
    for name, rows in state.items():
        fields = INV_FIELDS if name.startswith("inventory") else SALE_FIELDS if name.startswith("sales") else MOV_FIELDS
        write_csv(DATA / name, rows, fields)
    # Update published stock / catalog in the same commit as the ledger.
    for scope, (inv_name, _) in FILES.items():
        rows = state[inv_name]
        target = DOCS / ("mercado/inventario_actual.csv" if scope == "mercado" else "inventario_actual.csv")
        write_csv(target, rows, INV_FIELDS)
        menu_path = DOCS / ("menu_mercado.json" if scope == "mercado" else "menu.json")
        # Inventory is authoritative; keep catalog metadata when available.
        old = {x["item"]: x for x in json.loads(menu_path.read_text())}
        menu = []
        for r in rows:
            menu.append(dict(old.get(r["item"], {}), **r))
            menu[-1]["stock"] = int(r["stock"])
            menu[-1]["precio"] = float(r["precio"] or 0)
        menu_path.write_text(json.dumps(menu, ensure_ascii=False, indent=2)+"\n")
    write_csv(DOCS/"traspasos_detalle.csv",state["transfer_mercado.csv"],MOV_FIELDS)
    reconciliation=ledger.get("inventario-real-20261220-85-sabores-v1",{})
    adjustments=[]
    if reconciliation.get("status")=="confirmado":
        first=int(reconciliation["issue"])
        for entry in ledger.values():
            if entry.get("status")!="confirmado" or entry.get("type")!="ajuste" or int(entry["issue"])<=first:
                continue
            payload=entry["payload"]
            if "antes" in entry and "despues" in entry:
                adjustments.append(dict(fecha=entry["fecha"],item=payload["sku"],cantidad=int(entry["despues"])-int(entry["antes"]),scope=entry["scope"],issue=entry["issue"]))
    write_csv(DOCS/"ajustes_detalle.csv",adjustments,["fecha","item","cantidad","scope","issue"])
    report = {"generated_at": date.today().isoformat()}
    for tag,scope in (("general","normal"),("mercado","mercado")):
        rows=state[FILES[scope][0]]
        report[tag+"_items"]=len(rows)
        report[tag+"_stock_total"]=sum(int(r["stock"]) for r in rows if str(r.get("control_stock","1"))!="0")
    (DOCS/"report.json").write_text(json.dumps(report,indent=2)+"\n")
    write_csv(ROOT/"inventory.csv",state["inventory.csv"],INV_FIELDS)
    (DOCS / "movimientos.json").write_text(json.dumps(ledger, ensure_ascii=False, indent=2)+"\n")

def close_confirmed():
    ledger = receipts()
    for issue, p in candidates():
        r = ledger.get(p["client_txn_id"])
        if not r:
            continue
        matching = r["hash"] == digest(p)
        msg = ("Movimiento " + r["status"] + ". Folio original #" + str(r["issue"])) if matching else "ID reutilizado con contenido diferente: NO aplicado."
        api(f"/issues/{issue['number']}/comments", "POST", {"body": msg})
        api(f"/issues/{issue['number']}", "PATCH", {"state":"closed"})

if __name__ == "__main__":
    import sys
    if "--close" in sys.argv:
        close_confirmed()
    else:
        run()






