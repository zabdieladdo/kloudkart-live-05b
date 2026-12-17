# Offline check of the alert rule in tools/freshness_check.py: fake clock (10 s per check), fake lags, fake mail server.
# Lags: 0,25,31,40,14,20,14,14,14, then 50 for 710 s, then 10,10,0.  Run from the repo root: python3 evidence/alert/rule_check.py
import sys, os, types, importlib.util, json
sys.argv=['x','--state','/tmp/rule_check_state.json','--once']
os.environ.update(PGDATABASE='t', LANDING_DIR='/nonexistent')
spec=importlib.util.spec_from_file_location('fc','tools/freshness_check.py')
fc=importlib.util.module_from_spec(spec); sys.modules['psycopg']=types.SimpleNamespace(Error=Exception); spec.loader.exec_module(fc)
sent=[]
class S:
    def __init__(s,*a,**k): pass
    def __enter__(s): return s
    def __exit__(s,*a): pass
    def send_message(s,m): sent.append(m['Subject'])
fc.smtplib.SMTP=S
clock=[0.0]; fc.time.time=lambda: clock[0]
lags=[0,25,31,40,14,20,14,14,14,50]+[50]*70+[10,10,0]
it=iter(lags); fc.check=lambda f,k:(next(it),1,'f',True)
if os.path.exists(sys.argv[2]): os.remove(sys.argv[2])
for i,l in enumerate(lags):
    clock[0]=i*10; n=len(sent); fc.main()
    st=json.load(open(sys.argv[2]))
    if len(sent)>n: print(f"t={i*10}s lag={l} -> {sent[-1]}")
print("emails:",len(sent))
