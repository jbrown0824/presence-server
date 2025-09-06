import time, threading, asyncio, os
from flask import Flask, request, jsonify
from kasa import SmartPlug
from concurrent.futures import CancelledError

# ====== CONFIG ======
SECRET = "set-a-strong-token"   # change me

# Per-PC plug IPs (already correct for you):
PC_PLUGS = {
    "Sonic":    "192.168.68.67",
    "Tails":    "192.168.68.69",
    "Knuckles": "192.168.68.64",
}

# (Optional) map PC names to their laptop IPs for ping fallback:
PC_IPS = {
    "Sonic":    "192.168.68.53",
    "Tails":    "192.168.68.59",
    "Knuckles": None,            # fill when set up
}

GROUP_PLUG_IP = None            # e.g. "192.168.68.70" if you add a group plug

HEARTBEAT_TTL = 90              # seconds webhook counts as present
CHECK_INTERVAL = 5              # seconds between reevaluations
PING_ENABLED = True             # set False if you don't want ping fallback
PING_TIMEOUT = 1                # seconds for a ping try
PING_OK_FOR = 10                # seconds we’ll trust a ping result (tiny cache)
# =====================

app = Flask(__name__)

_present = {}              # name -> last_seen epoch (from /present)
_last_group_state = None
_lock = threading.Lock()

# Async loop thread for kasa I/O
_loop = asyncio.new_event_loop()
def _run_loop():
    asyncio.set_event_loop(_loop)
    _loop.run_forever()
threading.Thread(target=_run_loop, daemon=True).start()

# Cache
_plugs = {}
_ping_cache = {}           # name -> (last_ok_time)

def get_plug(ip: str) -> SmartPlug:
    plug = _plugs.get(ip)
    if plug is None:
        plug = SmartPlug(ip)
        _plugs[ip] = plug
    return plug

def ping_up(ip: str) -> bool:
    if not ip:
        return False
    # Linux ping: -c 1 (one packet), -W timeout (in seconds)
    rc = os.system(f"ping -c 1 -W {PING_TIMEOUT} {ip} > /dev/null 2>&1")
    return rc == 0

def is_active(name: str, now: float) -> bool:
    # Webhook presence valid?
    ts = _present.get(name)
    if ts and (now - ts <= HEARTBEAT_TTL):
        return True

    # Ping fallback
    if PING_ENABLED and name in PC_IPS and PC_IPS[name]:
        # small cache to avoid hammering ping
        last_ok = _ping_cache.get(name)
        if last_ok and (now - last_ok <= PING_OK_FOR):
            return True
        if ping_up(PC_IPS[name]):
            _ping_cache[name] = now
            return True

    return False

async def ensure_plug(ip: str, want_on: bool):
    try:
        plug = get_plug(ip)
        await plug.update()
        if want_on and not plug.is_on:
            await plug.turn_on()
        elif (not want_on) and plug.is_on:
            await plug.turn_off()
    except Exception as e:
        print(f"[plug {ip}] {e}")

async def reevaluate_outputs():
    global _last_group_state
    now = time.time()

    # Determine active PCs
    with _lock:
        names = list(PC_PLUGS.keys())
    active = {n for n in names if is_active(n, now)}

    # Per-PC plugs mirror presence
    tasks = []
    for name, ip in PC_PLUGS.items():
        want = name in active
        tasks.append(asyncio.create_task(ensure_plug(ip, want)))

    # Group plug (ON if any active)
    if GROUP_PLUG_IP:
        want_group = len(active) > 0
        if want_group != _last_group_state:
            tasks.append(asyncio.create_task(ensure_plug(GROUP_PLUG_IP, want_group)))
            _last_group_state = want_group

    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)

def trigger_reeval():
    try:
        asyncio.run_coroutine_threadsafe(reevaluate_outputs(), _loop)
    except (RuntimeError, CancelledError):
        pass

@app.route("/present")
def present():
    if request.args.get("token") != SECRET:
        return "forbidden", 403
    name = request.args.get("name")
    if not name:
        return "missing name", 400
    with _lock:
        _present[name] = time.time()
    trigger_reeval()  # immediate reaction
    return jsonify(ok=True, active=list(_present.keys()))

@app.route("/gone")
def gone():
    if request.args.get("token") != SECRET:
        return "forbidden", 403
    name = request.args.get("name")
    if not name:
        return "missing name", 400
    with _lock:
        _present.pop(name, None)
    trigger_reeval()
    return jsonify(ok=True, active=list(_present.keys()))

@app.route("/status")
def status():
    now = time.time()
    with _lock:
        hb = {k: v for k, v in _present.items()}
        plugs = dict(PC_PLUGS)
        ips = dict(PC_IPS)
    act = {n: is_active(n, now) for n in plugs.keys()}
    return jsonify(active=act, heartbeats=hb, plugs=plugs, ips=ips, group=GROUP_PLUG_IP)

def periodic():
    while True:
        time.sleep(CHECK_INTERVAL)
        trigger_reeval()

if __name__ == "__main__":
    threading.Thread(target=periodic, daemon=True).start()
    app.run(host="0.0.0.0", port=5080)
