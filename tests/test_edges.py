import sys,tempfile
from pathlib import Path
sys.path.insert(0,str(Path(__file__).parent.parent))
import edges as E
def run(seq,need=.03):
    r=E.GapRule(need);out=[]
    for i,(t,q) in enumerate(seq):
        d=r.step(1000,1000+t,*q)
        if d:out.append((t,d))
    return out
G=(.50,.51,.545,.555);N=(.50,.51,.50,.51)
assert E.gap(*G)==("UP",.55-.51) or abs(E.gap(*G)[1]-.04)<1e-9
assert E.gap(.50,.51,.45,.46)[0]=="DOWN" and abs(E.gap(.50,.51,.45,.46)[1]-.045)<1e-9
o=run([(20+i*.25,G) for i in range(40)]);assert len(o)==1 and o[0][0]==24.0 and o[0][1]["side"]=="UP",o       # 3 s held + 1 s delay, once
assert not run([(20+i*.25,G if i%10 else N) for i in range(40)])                                             # broken gap restarts the clock
assert not run([(20+i*.25,G) for i in range(40)],.06) and not run([(20+i*.25,(None,)*4) for i in range(40)])
assert not run([(1+i*.25,G) for i in range(30)])                                                             # too early in the round
f=[(100,101,99,100)]*20
assert E.snap_signal(f+[(100,103,100,102)])[0]=="DOWN" and E.snap_signal(f+[(100,100,97,98)])[0]=="UP"
u=[(100,120,80,100)]*16+[(100,102,99,101)]*5
assert E.snap_signal(u)==("DOWN","5 up candles in a row") and E.snap_signal(f+[(100,100.5,99.5,100.2)])[0] is None and E.snap_signal(f)[0] is None
b={"marketData":{"bids":[{"px":{"value":"0.48"},"qty":"5"},{"px":{"value":"0.47"},"qty":"50"}],"offers":[{"px":{"value":"0.50"},"qty":"100"}]}}
assert E.side_levels(b,"DOWN")==[(.52,5.0),(.53,50.0)] and abs(E.walk(E.side_levels(b,"DOWN"),10)-.525)<1e-9 and E.walk([(.5,1)],5) is None
L=E.Ledger(Path(tempfile.mkdtemp())/"e.json");L.add("gap3","s",1000,"DOWN",.5);assert L.has("gap3","s") and L.due(1050)==["s"]
r=L.settle("s",False)[0];assert r["won"] and abs(r["pnl"]-10*(.5-.0695*.25))<1e-3 and L.due(1050)==[] and E.report(L.rows)["gap3"]["n"]==1
assert E.overpays(.50,.42,.43,"UP") and not E.overpays(.50,.45,.46,"UP") and E.overpays(.50,.57,.58,"DOWN") and not E.overpays(.5,None,None,"UP")
L=E.Ledger(Path(tempfile.mkdtemp())/"x.json");q=L.add("gap6x","s",1000,"UP",.5);L.sell(q,.3);assert not q["won"] and abs(q["pnl"]-10*(.3-.0695*.21-.5-.0695*.25))<1e-3 and L.settle("s",True)==[]
s=E.report(L.rows)["gap6x"];assert s["n"]==1 and abs(s["net_cents"]+23.2)<.05,s
assert abs(E.brain_p(.5,.51,.5,.51)-.505)<.002 and E.brain_p(.5,.6,.5,.51) is None and E.brain_p(.5,.51,.6,.61)>.59
u=E.brain_pick(.50,.51,.62,.63);d=E.brain_pick(.49,.50,.37,.38);assert u["side"]=="UP" and d["side"]=="DOWN" and abs(u["edge"]-d["edge"])<1e-6 and u["edge"]>.07
B=E.BrainRule(1.0);q=(.50,.51,.62,.63);assert B.step(1,5,*q) is None and B.due is None and B.step(1,20,*q) is None and B.step(1,20.5,*q) is None
g=B.step(1,21.1,*q);assert g["side"]=="UP" and g["seen"]==.51 and B.step(1,30,*q) is None and E.BrainRule(1).step(1,20,.5,.51,.55,.56) is None
V=E.verdict
assert V({"n":20,"t":5})=="Too early to tell" and V({"n":150,"t":-2})=="Failing" and V({"n":150,"t":1})=="Still testing"
assert V({"n":300,"t":2.5,"halves":[1,1],"pnl":9})=="Passed" and V({"n":300,"t":2.5,"halves":[4,-1],"pnl":9})=="Did not pass"
print("edges tests ok")
