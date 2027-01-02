import sys,tempfile
from pathlib import Path
sys.path.insert(0,str(Path(__file__).parent.parent))
import speed as S,edges as E
q=(.50,.51,.62,.63)
assert S.signal("5m",1000,1020,*q)["side"]=="UP" and S.signal("5m",1000,1005,*q) is None and S.signal("5m",1000,1290,*q) is None
assert S.signal("1h",1000,4000,*q) and S.signal("5m",1000,1020,.5,.51,.53,.54) is None and S.signal("5m",1000,1020,None,None,.5,.6) is None
L=S.load(Path(tempfile.mkdtemp())/"s.json")
L.add("5m","a",300,"UP",.50,path=[.50,.50,.52,.54,.60,.60,.60,None]);L.add("5m","b",600,"DOWN",.40,path=[.40]*8)
L.settle("a",True);L.settle("b",True);c=S.curve(L.rows)["5m"]
assert c["signals"]==2 and c["at"]["0s"]["n"]==2 and c["at"]["0.2s"]["n"]==1 and c["at"]["2s"]["n"]==1
assert abs(c["at"]["0s"]["pnl"]-5*((1-.5-E.fee(.5))/.5+(-.4-E.fee(.4))/.4))<.01 and L.due(1e9)==[]
assert S.stamp_ms("1798323900123")==1798323900123 and S.stamp_ms(1798323900)==1798323900000 and abs(S.stamp_ms("2026-12-12T18:05:20.744528128Z")-S.stamp_ms("2026-12-12T18:05:20Z")-744.528)<.01 and S.stamp_ms("x") is None
g=S.Lag();[g.add("a",i) for i in range(100)];assert g.flush()["a"]=={"n":100,"half_under":50,"90pct_under":90} and g.flush()=={}
S.REGION="iad";assert [r["slug"] for r in S.here([{"slug":"old"},{"slug":"new","region":"iad"}])]==["new"];S.REGION="sfo";assert len(S.here([{"slug":"old"},{"slug":"new","region":"iad"}]))==1
T={"us":[(900,.5,.51),(1000,.5,.51),(1090,.6,.61)],"btc":[(0,100,None),(950,100,None),(970,110,None)],"main":[]}
assert S.race("UP",.51,1000,T)=={"window":90,"btc":30} and S.race("DOWN",.5,1000,T)["window"] is None and S.race("UP",.60,1000,T)["window"] is None
c=S.reach([{"won":True,"window":90,"px":.5,"btc":30},{"won":False,"window":None,"px":.5,"btc":None},{"won":True,"px":.5}])
assert c["signals"]==2 and c["stayed"]==1 and c["80ms"][0]==2 and c["100ms"][0]==1 and c["100ms"][1]<-5
print("speed tests ok")
