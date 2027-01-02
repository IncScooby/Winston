import sys,tempfile
from pathlib import Path
sys.path.insert(0,str(Path(__file__).parent.parent))
import snapk as S
W=1799971200-1799971200%900
def mins(f):return {W-900*21+60*i:(f(i),f(i)+1,f(i)-1,f(i)) for i in range(315)}
flat=lambda i:100+(i//15)%2
assert S.signal(mins(flat),W)==0
assert S.signal(mins(lambda i:flat(i)+(50 if i>=300 else 0)),W)==-1 and S.signal(mins(lambda i:flat(i)-(50 if i>=300 else 0)),W)==1       # breakout -> bet back
run=lambda i:200 if i==3 else 100+max(0,i//15-15)                                                                                          # 5 up in a row inside an older high
assert S.signal(mins(run),W)==-1
m=mins(flat);del m[W-60];assert S.signal(m,W) is None and S.signal(m,W,300)==0                                                                                       # last candle not in yet
bk=lambda u,b,a:{"bid":b,"ask":a,"UP":u,"DOWN":[(round(1-b,2),50)]}
assert S.order(bk([(.5,4),(.52,50)],.49,.5),"UP")==(.512,10,"") and S.order(bk([(.58,99)],.57,.58),"UP")[1]==0 and S.order(bk([(.5,3)],.49,.5),"UP")[2]=="book too thin" and S.order(bk([(.5,99)],.4,.5),"UP")[1]==0
assert S.ticker("ETH",1791647100)=="KXETH15M-26OCT101200-00" and S.rule_for(1791647100)=="ksnap_wkend" and S.rule_for(1791647100+3*86400)=="ksnap_wkday"
L=S.load(Path(tempfile.mkdtemp())/"s.json")
for i,(w,s) in enumerate(((1,"UP"),(1,"UP"),(0,"UP"))):L.add("ksnap_wkend",1000+900*(i//2),[["kal",f"T{i}",s,.5]],10);L.result("kal",f"T{i}",bool(w))
r=S.report(L.rows)["ksnap_wkend"];assert r["n"]==3 and r["moments"]==2 and r["won"]==2 and abs(r["pnl"]-(5-.18+5-.18-5-.18))<1e-6
print("snapk tests ok")
