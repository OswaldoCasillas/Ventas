import copy
import sys
import unittest
import tempfile
import json
from unittest.mock import patch
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import movements as m

def fixture():
    return {"inventory.csv":[{"item":"A","stock":"5","precio":"20","descripcion":"A"},{"item":"B","stock":"2","precio":"30","descripcion":"B"}],
            "inventory_mercado.csv":[{"item":"A","stock":"3","precio":"20","descripcion":"A"}],
            "sales.csv":[],"sales_mercado.csv":[],"production.csv":[],"transfer_mercado.csv":[]}
def request(typ="venta",**kwargs):
    return dict(type=typ,scope="normal",fecha="2026-12-18",client_txn_id="0123456789abcdef",metodo_pago="efectivo",items=[{"item":"A","cantidad":2,"precio":0}],**kwargs)
class Tests(unittest.TestCase):
    def test_zero_price(self):
        s=fixture(); r=m.process(s,request(),1); self.assertEqual(r["total"],"0.00");self.assertEqual(s["inventory.csv"][0]["stock"],"3")
    def test_decimal(self):
        s=fixture(); p=request();p["items"][0]["precio"]=0.1;self.assertEqual(m.process(s,p,1)["total"],"0.20")
    def test_reject_no_partial_commit(self):
        s=fixture();p=request();p["items"].append({"item":"B","cantidad":3,"precio":10})
        with self.assertRaises(m.Invalid):m.process(copy.deepcopy(s),p,1)
        self.assertEqual(s,fixture())
    def test_transfer(self):
        s=fixture();m.process(s,request("abasto"),2);self.assertEqual(s["inventory.csv"][0]["stock"],"3");self.assertEqual(s["inventory_mercado.csv"][0]["stock"],"5")
    def test_cancel(self):
        s=fixture();m.process(s,request(),1)
        m.process(s,request("cancelacion",issue_ref="1",notas="Error"),2)
        self.assertEqual(s["inventory.csv"][0]["stock"],"5")
        with self.assertRaises(m.Invalid):m.process(s,request("cancelacion",issue_ref="1",notas="Error"),3)
    def test_merma(self):
        s=fixture();p=request("merma");p["scope"]="mercado";m.process(s,p,1);self.assertEqual(s["inventory_mercado.csv"][0]["stock"],"1");self.assertEqual(s["inventory.csv"][0]["stock"],"5")
    def test_non_integer_invalid(self):
        s=fixture();p=request();p["items"][0]["cantidad"]=1.5
        with self.assertRaises(m.Invalid):m.process(s,p,1)
    def test_unknown_sku(self):
        p=request();p["items"][0]["item"]="NO"
        with self.assertRaises(m.Invalid):m.process(fixture(),p,1)
    def test_same_transaction_only_applied_once(self):
        with tempfile.TemporaryDirectory() as tmp:
            data, docs = Path(tmp)/"data", Path(tmp)/"docs"
            data.mkdir();docs.mkdir()
            original=fixture()
            for name, rows in original.items():
                m.write_csv(data/name,rows,m.INV_FIELDS if name.startswith("inventory") else m.SALE_FIELDS if name.startswith("sales") else m.MOV_FIELDS)
            for name in ("menu.json","menu_mercado.json"):
                (docs/name).write_text("[]")
            p=request()
            with patch.object(m,"DATA",data),patch.object(m,"DOCS",docs),patch.object(m,"ROOT",Path(tmp)),patch.object(m,"candidates",return_value=[({"number":1},p),({"number":2},p)]):
                m.run()
                m.run()
                self.assertEqual(len(m.read_csv("sales.csv")),1)
                self.assertEqual(m.read_csv("inventory.csv")[0]["stock"],"3")
                self.assertEqual(m.receipts()[p["client_txn_id"]]["status"],"confirmado")
    def test_untracked_sale(self):
        s=fixture();s["inventory.csv"][0].update(stock="0",control_stock="0")
        p=request();p["items"][0]["precio"]=25
        self.assertEqual(m.process(s,p,1)["total"],"50.00")
        self.assertEqual(s["inventory.csv"][0]["stock"],"0")
        with self.assertRaises(m.Invalid):m.process(s,request("produccion"),2)
    def test_production(self):
        s=fixture();m.process(s,request("produccion"),1);self.assertEqual(s["inventory.csv"][0]["stock"],"7")
    def test_correction(self):
        s=fixture();m.process(s,request(),1)
        p=request("correccion",issue_ref="1",notas="Cambio");p["items"]=[{"item":"B","cantidad":1,"precio":30}]
        self.assertEqual(m.process(s,p,2)["total"],"30.00");self.assertEqual(s["inventory.csv"][0]["stock"],"5");self.assertEqual(s["inventory.csv"][1]["stock"],"1")
if __name__=="__main__": unittest.main()
