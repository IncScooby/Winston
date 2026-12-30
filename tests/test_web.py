import sys,tempfile
from pathlib import Path
sys.path.insert(0,str(Path(__file__).parent.parent))
import web as W
assert W.kal_ticker("15m",1798611300)=="KXBTC15M-26DEC300130-30" and W.kal_ticker("5m",1798611300)=="KXBTC5M-26DEC300120-20"
k=W.kal_book({"orderbook_fp":{"no_dollars":[["0.29","5"],["0.30","9"]],"yes_dollars":[["0.65","2"],["0.68","7"]]}})
assert (k["bid"],k["ask"])==(.68,.7) and k["UP"][0]==(.7,9.0) and k["DOWN"][0]==(.32,7.0)
assert W.fee("kal",.5,10)==.18 and abs(W.fee("us",.5,10)-.17375)<1e-9
def bk(u,d,ts):return {"UP":[(u,100)],"DOWN":[(d,100)],"ts":ts}
a=W.Arb();us=bk(.45,.57,0)
assert a.step(1,10,us,bk(.6,.45,10)) is None and a.step(1,10.2,us,bk(.6,.45,10)) is None and a.due is None   # same Kalshi book counts once
assert a.step(1,11,us,bk(.6,.45,11)) is None and a.due and a.step(1,11.9,us,bk(.6,.45,11.9)) is None
d=a.step(1,12.1,us,bk(.6,.45,12.05));assert d["up_at"]=="us" and d["dn_at"]=="kal" and a.step(1,20,us,bk(.6,.45,20)) is None
b=W.Arb();[b.step(1,t,us,bk(.6,.52,t)) for t in(10,11,12)];assert b.due is None                              # 97c + 3.5c fees is no lock
L=W.Ledger(Path(tempfile.mkdtemp())/"w.json");r=L.add("arb5",1000,[["us","s","UP",.45],["kal","K","DOWN",.45]],10)
assert L.due(1100)==[("kal","K"),("us","s")] and L.result("us","s",True)==[] and L.due(1100)==[("kal","K")]
x=L.result("kal","K",True)[0];assert abs(x["pnl"]-(10-9-W.fee("us",.45,10)-W.fee("kal",.45,10)))<1e-3
L.add("arb5",2000,[["us","s2","UP",.45],["kal","K2","DOWN",.45]],10);L.result("us","s2",False);assert L.result("kal","K2",True)[0]["pnl"]<-9  # venues disagreeing would show as a loss
assert W.report(L.rows)["arb5"]["n"]==2 and W.Gap("1h").t_to==3580
print("web tests ok")
