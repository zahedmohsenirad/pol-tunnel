#!/bin/bash
set -euo pipefail
d=$(mktemp -d)
trap 'rm -rf -- "$d"' EXIT
cd "$d"
cat > pol.py <<'POL_FILE_END'
import os
creds=os.getenv('CREDENTIALS_DIRECTORY','.')
import asyncio as a, ssl, json, secrets, time, sys, ipaddress
from pathlib import Path
from collections import defaultdict

cfg=json.loads(Path('config').read_text())
edge=cfg['role']=='iran'
host=cfg['host']
ports=cfg['ports']
link=cfg['link']
token=Path(creds,'token').read_text().strip()
ctx=ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT if edge else ssl.PROTOCOL_TLS_SERVER)
ctx.minimum_version=ssl.TLSVersion.TLSv1_3
ctx.load_cert_chain('cert',os.path.join(creds,'key'))
ctx.load_verify_locations('peer')
ctx.verify_mode=ssl.CERT_REQUIRED
stats=defaultdict(int)
active=set()
paused=Path(os.getenv('STATE_DIRECTORY','/var/lib/pol'),'paused')
enabled=not paused.exists()
status='در انتظار اتصال'
last='—'

async def connect():
    return await a.wait_for(a.open_connection(host,link,ssl=ctx,server_hostname='outside'),10)

async def relay(r,w,p=None):
    global last, status
    if not enabled or len(active)>=2048:
        w.close()
        return
    task=a.current_task()
    active.add(task)
    writers=[w]
    jobs=[]
    try:
        if edge:
            rr,ww=await connect()
            writers.append(ww)
            ww.write(p.to_bytes(2,'big'))
            await ww.drain()
        else:
            p=int.from_bytes(await a.wait_for(r.readexactly(2),8),'big')
            if p==0:
                status=time.strftime("%Y-%m-%d %H:%M:%S UTC",time.gmtime())
                w.write(b'OK')
                await w.drain()
                return
            if p not in ports:
                return
            rr,ww=await a.wait_for(a.open_connection('127.0.0.1',p),5)
            writers.append(ww)
        stats['total']+=1
        async def pump(src,dst,key):
            while True:
                data=await src.read(65536)
                if not data:
                    return
                dst.write(data)
                await dst.drain()
                stats[key]+=len(data)
        jobs=[a.create_task(pump(r,ww,'up')),a.create_task(pump(rr,w,'down'))]
        done,_=await a.wait(jobs,return_when=a.FIRST_COMPLETED)
        for j in done:
            j.result()
    except Exception as e:
        stats['errors']+=1
        last=time.strftime('%H:%M:%S')+' '+type(e).__name__
        print(e, file=sys.stderr)
    finally:
        for j in jobs:
            j.cancel()
        for out in writers:
            out.close()
        active.discard(task)
        await a.gather(*jobs,return_exceptions=True)

async def probe():
    global status
    while True:
        try:
            t=time.monotonic()
            r,w=await connect()
            try:
                w.write(b'\0\0')
                await w.drain()
                ok=await a.wait_for(r.readexactly(2),5)
                status=str(round((time.monotonic()-t)*1000))+' ms' if ok==b'OK' else 'خطا'
            finally:
                w.close()
        except Exception as e:
            status='قطع — '+type(e).__name__
        await a.sleep(10)

page="""<!doctype html><html lang=fa dir=rtl><meta charset=utf-8><meta name=viewport content="width=device-width, initial-scale=1"><title>پل | مدیریت تونل</title>
<style>body{background:#091624;color:#eef6ff;font:16px/2 Tahoma,sans-serif;margin:8vh auto;padding:0 5%;max-width:880px}header,section{display:flex;align-items:center;justify-content:space-between;gap:14px;flex-wrap:wrap}article,aside{background:#11263b;border:1px solid #274058;padding:22px;border-radius:18px;flex:1;min-width:145px}b{display:block;font: bold 26px/2 monospace;color:#65ebca;text-align:right;direction:ltr}aside{margin:18px 0}button,input{font:inherit;border:0;border-radius:9px;padding:7px 16px;max-width:85%}button{background:#65ebca;cursor:pointer;color:#072435}small,footer{color:#abc1da}h1{margin:0}#msg{color:#ffbe87}</style>
<header><h1>پل <small> / مدیریت تونل</small></h1><span id="role"></span></header>
<p id=msg></p><form><input type=password required placeholder="کلید مدیریت"> <button>ورود</button></form>
<main hidden><aside><header><span id=state></span><button id=toggle></button></header><div id=route></div><small id=health></small></aside>
<section><article>اتصال فعال<b id=n></b></article><article>ارسال به خارج<b id=u></b></article><article>دریافت از خارج<b id=d></b></article></section>
<aside id=log></aside><footer>آمار از شروع سرویس، بدون سربار شبکه • به‌روزرسانی هر ۳ ثانیه</footer></main>
<script>
const el=id=>document.getElementById(id),set=(id,v)=>el(id).textContent=v,form=document.querySelector('form'),main=document.querySelector('main');
let key='',on=false;
async function refresh(action='status'){
try{
let r=await fetch('/'+action,{method:'POST',headers:{Authorization:'Bearer '+key}});
if(!r.ok)throw Error('ورود ناموفق یا درخواست رد شد');
let s=await r.json();main.hidden=false;form.hidden=true;set('msg','');on=s.enabled;
set('role',s.edge?'ایران':'خارج');set('state',on?'● فعال':'○ متوقف');set('toggle',on?'توقف و قطع اتصال‌ها':'فعال‌سازی');
set('route','پورت‌های کاربر '+s.ports.join(' ، ')+' | پورت تونل '+s.link);
set('health',s.edge?'زمان برقراری ارتباط امن با خارج‌ '+s.status:'آخرین بررسی موفق از ایران‌ '+s.status);
set('n',s.n);for(let [id,k] of [['u','up'],['d','down']])set(id,((s[k]||0)/1048576).toFixed(2)+' MiB');
set('log','کل اتصال‌ها '+(s.total||0)+' | خطاها '+(s.errors||0)+' | آخرین خطا '+s.last)
}catch(e){set('msg',e.message)}}
form.onsubmit=e=>{e.preventDefault();key=form.elements[0].value;form.reset();refresh()};
el('toggle').onclick=()=>{if(!on||confirm('همه اتصال‌ها قطع شوند؟'))refresh(on?'stop':'start')};
setInterval(()=>{if(!main.hidden)refresh()},3000)
</script></html>"""

async def panel(r,w):
    global enabled
    try:
        lines=(await a.wait_for(r.readuntil(b'\r\n\r\n'),5)).decode('latin1').split('\r\n')
        method,path,_=lines[0].split()
        headers={k.lower():v.strip() for k,v in (x.split(':',1) for x in lines[1:] if ':' in x)}
        code='200 OK'
        mime='application/json'
        if method=='GET' and path=='/':
            body=page
            mime='text/html'
        elif method=='POST' and path in ('/status','/start','/stop') and secrets.compare_digest(headers.get('authorization','').encode(),('Bearer '+token).encode()):
            if path=='/stop':
                paused.touch()
                enabled=False
                for task in active:
                    task.cancel()
            elif path=='/start':
                paused.unlink(missing_ok=True)
                enabled=True
            body=json.dumps(dict(stats,enabled=enabled,edge=edge,ports=ports,link=link,n=len(active),status=status,last=last))
        else:
            code='403 Forbidden'
            body='{}'
        w.write(f"HTTP/1.1 {code}\r\nContent-Type: {mime}; charset=utf-8\r\nCache-Control: no-store\r\nX-Frame-Options: DENY\r\nConnection: close\r\n\r\n".encode()+body.encode())
        await w.drain()
    except Exception:
        pass
    finally:
        w.close()

async def main():
    servers=[await a.start_server(panel,'127.0.0.1',9180,limit=8192)]
    if edge:
        for p in ports:
            servers.append(await a.start_server(lambda r,w,p=p:relay(r,w,p),'0.0.0.0',p,backlog=1024))
        a.create_task(probe())
    else:
        servers.append(await a.start_server(relay,'0.0.0.0',link,ssl=ctx,ssl_handshake_timeout=8,backlog=1024))
    await a.gather(*(s.serve_forever() for s in servers))
a.run(main())
POL_FILE_END
cat > install.sh <<'POL_FILE_END'
#!/bin/bash
set -euo pipefail
umask 077
cd "$(dirname "$0")"
dir=/etc/pol
if [[ $1 == init ]]; then
  role=$2
  [[ $role == iran || $role == outside ]]
  [[ ! -e $dir && ! -e /etc/systemd/system/pol.service ]] || { echo "Already installed"; exit 1; }
  python3 - "$role" "$3" "$4" "${5:-8443}" > /dev/null <<'PY'
import sys,ipaddress
_,role,host,ports,link=sys.argv
if role=='iran': ipaddress.IPv4Address(host)
ps=list(map(int,ports.split(',')))+[int(link)]
assert len(ps)==len(set(ps)) and all(1024<=p<=65535 and p!=9180 for p in ps)
PY
  install -d -m 755 "$dir"
  python3 - "$role" "$3" "$4" "${5:-8443}" > "$dir/config" <<'PY'
import sys,json
_,role,host,ports,link=sys.argv
print(json.dumps(dict(role=role,host=host,ports=list(map(int,ports.split(','))),link=int(link))))
PY
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 730 -subj "/CN=$role" -addext "subjectAltName=DNS:$role" -addext "basicConstraints=critical,CA:FALSE" -keyout "$dir/key" -out "$dir/cert"
  openssl rand -hex 24 > "$dir/token"
  install -m 644 pol.py "$dir/pol.py"
  cat > /etc/systemd/system/pol.service <<'UNIT'
[Unit]
Description=Pol TCP relay
After=network-online.target
Wants=network-online.target
[Service]
DynamicUser=yes
StateDirectory=pol
WorkingDirectory=/etc/pol
LoadCredential=key:/etc/pol/key
LoadCredential=token:/etc/pol/token
ExecStart=/usr/bin/python3 -B /etc/pol/pol.py
Restart=on-failure
RestartSec=4
NoNewPrivileges=yes
ProtectSystem=strict
ProtectHome=yes
PrivateTmp=yes
LimitNOFILE=65536
[Install]
WantedBy=multi-user.target
UNIT
  chmod 644 "$dir"/{cert,config} /etc/systemd/system/pol.service
  systemctl daemon-reload
  echo 'Public certificate:'
  base64 -w0 "$dir/cert"; echo
elif [[ $1 == pair ]]; then
  read -rp 'Paste peer public certificate: ' peer
  printf '%s' "$peer" | base64 -d | openssl x509 -out "$dir/peer.new"
  ! cmp -s "$dir/peer.new" "$dir/cert" || exit 1
  chmod 644 "$dir/peer.new"
  mv "$dir/peer.new" "$dir/peer"
  systemctl enable pol
  systemctl restart pol
  sleep 1
  systemctl is-active pol
  echo 'Private panel token:'
  cat "$dir/token"
else
  echo 'Use init or pair'
  exit 1
fi
POL_FILE_END
cat > setup.sh <<'POL_FILE_END'
#!/bin/bash
set -euo pipefail
exec </dev/tty
cd "$(dirname "$0")"
if [[ ! -f /etc/pol/cert ]]; then
  if ! command -v openssl >/dev/null || ! command -v python3 >/dev/null; then
    apt-get update
    apt-get install -y python3 openssl
  fi
  read -rp '1) Outside  2) Iran > ' side
  host=-
  case "$side" in
    1) role=outside ;;
    2) role=iran; read -rp 'Outside IPv4: ' host ;;
    *) exit 1 ;;
  esac
  read -rp 'Xray TCP ports [2053]: ' ports
  read -rp 'Tunnel TCP port [8443]: ' link
  bash install.sh init "$role" "$host" "${ports:-2053}" "${link:-8443}"
else
  echo 'Public certificate:'
  base64 -w0 /etc/pol/cert; echo
fi
echo 'Copy the line above to the other server. Only exchange PUBLIC certificates.'
bash install.sh pair
POL_FILE_END
bash setup.sh
