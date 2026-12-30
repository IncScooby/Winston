import sys,tempfile
from pathlib import Path
sys.path.insert(0,str(Path(__file__).parent.parent))
import web as W
assert W.kal_ticker("15m",1798611300)=="KXBTC15M-26DEC300130-30" and W.kal_ticker("5m",1798611300)=="KXBTC5M-26DEC300120-20"
k=W.kal_book({"orderbook_fp":{"no_dollars":[["0.29","5"],["0.30","9"]],"yes_dollars":[["0.65","2"],["0.68","7"]]}})
assert (k["bid"],k["ask"])==(.68,.7) and k["UP"][0]==(.7,9.0) and k["DOWN"][0]==(.32,7.0)
assert W.fee("kal",.5,10)==.18 and abs(W.fee("us",.5,10)-.17375)<1e-9
def bk(u,d,ts,us=(.45,.57)):return {"UP":[(u,100)],"DOWN":[(d,100)],"ts":ts,"us":{"UP":[(us[0],100)],"DOWN":[(us[1],100)]}}
assert W.pair_cost(bk(.6,.45,1)["us"],bk(.6,.45,1))==(.9352,"us","kal") or abs(W.pair_cost(bk(.6,.45,1)["us"],bk(.6,.45,1))[0]-.9352)<.001
a=W.Arb();assert a.step(1,bk(.6,.45,10)) is None and a.due and a.step(1,bk(.6,.45,10)) is None                 # the same book again changes nothing
d=a.step(1,bk(.6,.55,11));assert d["up_at"]=="us" and d["dn_at"]=="kal" and a.step(1,bk(.6,.45,12)) is None     # filled on the next pair, once a round
b=W.Arb();[b.step(1,bk(.6,.52,t)) for t in(10,11,12)];assert b.due is None                                      # 97c + 3.5c fees is no lock
c=W.Arb();x=bk(.6,.45,10);x["us"]=None;assert c.step(1,x) is None and c.due is None
L=W.Ledger(Path(tempfile.mkdtemp())/"w.json");r=L.add("arb5s",1000,[["us","s","UP",.45],["kal","K","DOWN",.45]],10)
assert L.due(1100)==[("kal","K"),("us","s")] and L.result("us","s",True)==[] and L.due(1100)==[("kal","K")]
x=L.result("kal","K",True)[0];assert abs(x["pnl"]-(10-9-W.fee("us",.45,10)-W.fee("kal",.45,10)))<1e-3
L.add("arb5s",2000,[["us","s2","UP",.45],["kal","K2","DOWN",.45]],10);L.result("us","s2",False);assert L.result("kal","K2",True)[0]["pnl"]<-9  # venues disagreeing would show as a loss
assert W.report(L.rows)["arb5s"]["n"]==2 and W.Gap("1h").t_to==3580
print("web tests ok")
