import os, json, time, uuid, asyncio, secrets
import httpx
from datetime import datetime, timedelta, timezone
from typing import Optional
from fastapi import FastAPI, Header, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from sqlalchemy import create_engine, text
import re

ASIN_RE = re.compile(r"^[A-Z0-9]{10}$")

def norm_asin(s: str) -> str:
    a = (s or "").strip().upper()
    if not ASIN_RE.match(a):
        raise HTTPException(400, "ASIN non valido (deve essere 10 caratteri A-Z/0-9).")
    return a

# --- CONFIG ---
ADMIN_TOKEN = os.getenv("ADMIN_TOKEN", "mindflyer")
DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql+psycopg://coordinator:coordinator@postgres:5432/coordinator"
)
engine = create_engine(DATABASE_URL, pool_pre_ping=True)
app = FastAPI(title="Coordinator VPS")

# Coda per i messaggi Telegram (FIFO)
telegram_queue: asyncio.Queue = asyncio.Queue()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

def now_utc():
    return datetime.now(timezone.utc)

# --- DB HELPERS ---
def get_setting(conn, key, default=""):
    r = conn.execute(text("SELECT value FROM system_settings WHERE key=:k"), {"k": key}).fetchone()
    return r.value if r else default

def set_setting(conn, key, value):
    conn.execute(
        text("""
            INSERT INTO system_settings (key, value)
            VALUES (:k, :v)
            ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
        """),
        {"k": key, "v": value},
    )

def log_event(conn, msg):
    print(f"[LOG] {msg}")
    try:
        conn.execute(text("INSERT INTO system_logs (msg) VALUES (:m)"), {"m": msg})
        conn.execute(text("DELETE FROM system_logs WHERE id NOT IN (SELECT id FROM system_logs ORDER BY id DESC LIMIT 200)"))
    except:
        pass

def require_admin(auth: Optional[str] = Header(None)):
    if (not auth) or (not auth.startswith("Bearer ")) or (auth.split(" ", 1)[1] != ADMIN_TOKEN):
        raise HTTPException(403)

def require_worker_auth(auth, worker_id):
    if not auth or not auth.startswith("Bearer "):
        raise HTTPException(401)
    sec = auth.split(" ", 1)[1]
    with engine.begin() as conn:
        row = conn.execute(
            text("SELECT secret FROM workers WHERE id=CAST(:id AS uuid)"),
            {"id": worker_id}
        ).fetchone()
    if (not row) or (row[0] != sec):
        raise HTTPException(403)

# --- PUSHOVER ---
async def send_pushover(msg: str, url: str = "", title: str = "VINE TARGET"):
    """Invia notifica Pushover. Usa system_settings: pushover_app_token, pushover_user_key, pushover_emergency (0/1)."""
    with engine.begin() as conn:
        token = get_setting(conn, "pushover_app_token")
        user = get_setting(conn, "pushover_user_key")
        emergency = get_setting(conn, "pushover_emergency", "1")

    if not token or not user:
        return

    data = {"token": token, "user": user, "message": msg, "title": title}
    if url:
        data["url"] = url

    # Priority 2 = Emergency: ripete finché non confermi
    if str(emergency).strip().lower() in ("1", "true", "yes", "y"):
        data.update({"priority": 2, "retry": 30, "expire": 1800, "sound": "siren"})

    async with httpx.AsyncClient() as client:
        try:
            r = await client.post("https://api.pushover.net/1/messages.json", data=data, timeout=15)
            if r.status_code >= 400:
                print(f"[PUSHOVER] HTTP {r.status_code}: {r.text}")
        except Exception as e:
            print(f"[PUSHOVER] Err: {e}")

# --- TELEGRAM WORKER (CONSUMATORE DI CODA) ---
async def telegram_worker():
    print("Avvio Telegram Worker (Delay configurabile)...")
    while True:
        text_msg, photo_url = await telegram_queue.get()
        try:
            with engine.begin() as conn:
                t = get_setting(conn, "telegram_bot_token")
                c = get_setting(conn, "telegram_chat_id")
                # ✅ delay configurabile da DB
                try:
                    delay = int(get_setting(conn, "telegram_delay_seconds", "3"))
                except:
                    delay = 3
                if delay < 0:
                    delay = 0

            if t and c:
                async with httpx.AsyncClient() as client:
                    pl = {"chat_id": c, "parse_mode": "HTML"}
                    if photo_url:
                        pl.update({"photo": photo_url, "caption": text_msg})
                        await client.post(f"https://api.telegram.org/bot{t}/sendPhoto", json=pl, timeout=15)
                    else:
                        pl["text"] = text_msg
                        await client.post(f"https://api.telegram.org/bot{t}/sendMessage", json=pl, timeout=15)

            # ✅ attende il delay configurato prima di inviare il prossimo
            await asyncio.sleep(delay)

        except Exception as e:
            print(f"Errore invio TG: {e}")
        finally:
            telegram_queue.task_done()

# --- SCHEDULER (GENERATORE JOB) ---
def pick_worker(conn):
    cut = now_utc() - timedelta(seconds=180)
    ws = conn.execute(
        text("SELECT id::text FROM workers WHERE enabled=true AND last_seen >= :c ORDER BY created_at"),
        {"c": cut}
    ).fetchall()
    if not ws:
        return None
    rr = conn.execute(text("SELECT rr_cursor FROM scheduler_rr WHERE id=1")).fetchone()
    idx = int(rr.rr_cursor if rr else 0) % len(ws)
    target = ws[idx].id
    conn.execute(text("UPDATE scheduler_rr SET rr_cursor=:c, updated_at=NOW() WHERE id=1"), {"c": (idx+1) % len(ws)})
    return target

async def job_scheduler():
    while True:
        try:
            with engine.begin() as conn:
                try:
                    interval = int(get_setting(conn, "scan_interval_seconds", "180"))
                except:
                    interval = 180
                if interval < 30:
                    interval = 30

            await asyncio.sleep(interval)

            with engine.begin() as conn:
                target = pick_worker(conn)
                if target:
                    conn.execute(
                        text("""
                            INSERT INTO jobs (id, type, payload, status, target_worker_id)
                            VALUES (CAST(:id AS uuid), 'REFRESH_VINE', '{}'::jsonb, 'queued', CAST(:tw AS uuid))
                        """),
                        {"id": str(uuid.uuid4()), "tw": target}
                    )
                    log_event(conn, f"Scheduler: Scansione assegnata a {target}")
        except Exception as e:
            print(f"SchedErr: {e}")
            await asyncio.sleep(10)

@app.on_event("startup")
def _startup():
    with engine.begin() as conn:
        # Tabelle base
        conn.execute(text("CREATE TABLE IF NOT EXISTS workers (id UUID PRIMARY KEY, name TEXT, secret TEXT NOT NULL, enabled BOOLEAN NOT NULL DEFAULT TRUE, last_seen TIMESTAMPTZ, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())"))
        conn.execute(text("CREATE TABLE IF NOT EXISTS worker_pairings (code TEXT PRIMARY KEY, worker_id UUID NOT NULL REFERENCES workers(id) ON DELETE CASCADE, expires_at TIMESTAMPTZ NOT NULL)"))
        conn.execute(text("CREATE TABLE IF NOT EXISTS scheduler_rr (id INT PRIMARY KEY DEFAULT 1, rr_enabled BOOLEAN NOT NULL DEFAULT TRUE, rr_only_active BOOLEAN NOT NULL DEFAULT TRUE, rr_cursor INT NOT NULL DEFAULT 0, updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW())"))
        conn.execute(text("INSERT INTO scheduler_rr (id) VALUES (1) ON CONFLICT (id) DO NOTHING"))
        conn.execute(text("CREATE TABLE IF NOT EXISTS jobs (id UUID PRIMARY KEY, type TEXT NOT NULL, payload JSONB NOT NULL DEFAULT '{}'::jsonb, status TEXT NOT NULL DEFAULT 'queued', leased_by UUID, lease_expires_at TIMESTAMPTZ, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), started_at TIMESTAMPTZ, finished_at TIMESTAMPTZ, error TEXT, target_worker_id UUID, result JSONB NOT NULL DEFAULT '{}'::jsonb)"))
        conn.execute(text("CREATE INDEX IF NOT EXISTS idx_jobs_lease_expires ON jobs(lease_expires_at)"))
        conn.execute(text("CREATE TABLE IF NOT EXISTS system_settings (key TEXT PRIMARY KEY, value TEXT)"))
        conn.execute(text("CREATE TABLE IF NOT EXISTS system_logs (id SERIAL PRIMARY KEY, ts TIMESTAMPTZ DEFAULT NOW(), msg TEXT)"))

        # Deduplica prodotti e target
        conn.execute(text("CREATE TABLE IF NOT EXISTS seen_items (asin TEXT PRIMARY KEY, first_seen TIMESTAMPTZ DEFAULT NOW())"))
        conn.execute(text("CREATE TABLE IF NOT EXISTS target_asins (asin TEXT PRIMARY KEY, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), enabled BOOLEAN NOT NULL DEFAULT TRUE, last_seen_at TIMESTAMPTZ, last_pushover_at TIMESTAMPTZ)"))

        # Defaults settings (NON sovrascrive se esistono)
        conn.execute(text("INSERT INTO system_settings (key,value) VALUES ('scan_interval_seconds','180') ON CONFLICT (key) DO NOTHING"))
        conn.execute(text("INSERT INTO system_settings (key,value) VALUES ('telegram_delay_seconds','3') ON CONFLICT (key) DO NOTHING"))
        conn.execute(text("INSERT INTO system_settings (key,value) VALUES ('pushover_emergency','1') ON CONFLICT (key) DO NOTHING"))
        conn.execute(text("INSERT INTO system_settings (key,value) VALUES ('pushover_app_token','') ON CONFLICT (key) DO NOTHING"))
        conn.execute(text("INSERT INTO system_settings (key,value) VALUES ('pushover_user_key','') ON CONFLICT (key) DO NOTHING"))
        conn.execute(text("INSERT INTO system_settings (key,value) VALUES ('telegram_bot_token','') ON CONFLICT (key) DO NOTHING"))
        conn.execute(text("INSERT INTO system_settings (key,value) VALUES ('telegram_chat_id','') ON CONFLICT (key) DO NOTHING"))

    asyncio.create_task(job_scheduler())
    asyncio.create_task(telegram_worker())

# --- API MODELS ---
class SettingsModel(BaseModel):
    telegram_bot_token: str
    telegram_chat_id: str
    scan_interval_seconds: int
    telegram_delay_seconds: int = 3  # ✅ nuovo
    pushover_app_token: str = ""
    pushover_user_key: str = ""
    pushover_emergency: int = 1

@app.get("/admin/settings")
def get_settings_api(authorization: Optional[str] = Header(None)):
    require_admin(authorization)
    with engine.begin() as conn:
        return {
            "telegram_bot_token": get_setting(conn, "telegram_bot_token"),
            "telegram_chat_id": get_setting(conn, "telegram_chat_id"),
            "scan_interval_seconds": int(get_setting(conn, "scan_interval_seconds", "180")),
            "telegram_delay_seconds": int(get_setting(conn, "telegram_delay_seconds", "3")),  # ✅ nuovo
            "pushover_app_token": get_setting(conn, "pushover_app_token"),
            "pushover_user_key": get_setting(conn, "pushover_user_key"),
            "pushover_emergency": int(get_setting(conn, "pushover_emergency", "1")),
        }

@app.post("/admin/settings")
def save_settings_api(s: SettingsModel, authorization: Optional[str] = Header(None)):
    require_admin(authorization)
    with engine.begin() as conn:
        set_setting(conn, "telegram_bot_token", s.telegram_bot_token)
        set_setting(conn, "telegram_chat_id", s.telegram_chat_id)
        set_setting(conn, "scan_interval_seconds", str(s.scan_interval_seconds))

        # ✅ salva delay telegram
        try:
            d = int(s.telegram_delay_seconds)
        except:
            d = 3
        if d < 0:
            d = 0
        set_setting(conn, "telegram_delay_seconds", str(d))

        # ✅ NON azzerare pushover se arriva vuoto: aggiorna solo se non vuoto
        if (s.pushover_app_token or "").strip():
            set_setting(conn, "pushover_app_token", s.pushover_app_token.strip())
        if (s.pushover_user_key or "").strip():
            set_setting(conn, "pushover_user_key", s.pushover_user_key.strip())
        set_setting(conn, "pushover_emergency", str(int(s.pushover_emergency)))

    return {"ok": True}

@app.get("/admin/logs")
def get_logs(limit: int = 50, authorization: Optional[str] = Header(None)):
    require_admin(authorization)
    with engine.begin() as conn:
        rows = conn.execute(
            text("SELECT ts, msg FROM system_logs ORDER BY id DESC LIMIT :l"),
            {"l": limit}
        ).fetchall()
    return [{"ts": r.ts.strftime("%H:%M:%S"), "msg": r.msg} for r in rows]

class PairReq(BaseModel):
    code: str

@app.post("/api/pair")
def api_pair(req: PairReq):
    with engine.begin() as conn:
        row = conn.execute(
            text("SELECT worker_id::text, expires_at FROM worker_pairings WHERE code=:c"),
            {"c": req.code.strip()}
        ).fetchone()
        if (not row) or (row.expires_at < now_utc()):
            raise HTTPException(404)
        sec = conn.execute(
            text("SELECT secret FROM workers WHERE id=CAST(:id AS uuid)"),
            {"id": row.worker_id}
        ).fetchone()
        conn.execute(text("DELETE FROM worker_pairings WHERE code=:c"), {"c": req.code.strip()})
    return {"worker_id": row.worker_id, "worker_secret": sec[0]}

@app.post("/api/workers/{worker_id}/heartbeat")
def heartbeat(worker_id: str, authorization: Optional[str] = Header(None)):
    require_worker_auth(authorization, worker_id)
    with engine.begin() as conn:
        conn.execute(text("UPDATE workers SET last_seen=NOW() WHERE id=CAST(:id AS uuid)"), {"id": worker_id})
    return {"ok": True}

class PollRes(BaseModel):
    job_id: Optional[str] = None
    type: Optional[str] = None
    payload: Optional[dict] = None

@app.post("/api/workers/{worker_id}/poll", response_model=PollRes)
def poll(worker_id: str, wait: int = 0, authorization: Optional[str] = Header(None)):
    require_worker_auth(authorization, worker_id)
    deadline = time.time() + max(0, min(wait, 55))
    while True:
        with engine.begin() as conn:
            now = now_utc()
            row = conn.execute(text("""
                SELECT id::text, type, payload
                FROM jobs
                WHERE status='queued'
                  AND (lease_expires_at IS NULL OR lease_expires_at < :now)
                  AND (target_worker_id IS NULL OR target_worker_id = CAST(:wid AS uuid))
                ORDER BY created_at ASC
                LIMIT 1
            """), {"now": now, "wid": worker_id}).fetchone()
            if row:
                conn.execute(text("""
                    UPDATE jobs
                    SET status='leased',
                        leased_by=CAST(:wid AS uuid),
                        lease_expires_at=:lu,
                        started_at=COALESCE(started_at, :now)
                    WHERE id=CAST(:id AS uuid)
                """), {"wid": worker_id, "lu": now + timedelta(seconds=90), "now": now, "id": row.id})
                return PollRes(job_id=row.id, type=row.type, payload=row.payload)
        if time.time() >= deadline:
            return PollRes()
        time.sleep(1)

class CompleteReq(BaseModel):
    job_id: str
    status: str
    result: dict = {}
    error: Optional[str] = None

@app.post("/api/workers/{worker_id}/complete")
def complete(worker_id: str, req: CompleteReq, authorization: Optional[str] = Header(None)):
    require_worker_auth(authorization, worker_id)
    with engine.begin() as conn:
        conn.execute(text("""
            UPDATE jobs
            SET status=:st,
                finished_at=NOW(),
                result=CAST(:res AS jsonb),
                error=:err,
                lease_expires_at=NULL
            WHERE id=CAST(:id AS uuid)
              AND leased_by=CAST(:wid AS uuid)
        """), {"st": req.status, "res": json.dumps(req.result), "err": req.error, "id": req.job_id, "wid": worker_id})
    return {"ok": True}

class WorkerEventReq(BaseModel):
    type: str
    payload: Optional[dict] = None

@app.post("/api/workers/{worker_id}/event")
async def worker_event(worker_id: str, req: WorkerEventReq, authorization: Optional[str] = Header(None)):
    require_worker_auth(authorization, worker_id)

    if req.type == "NEW_PRODUCTS":
        pl = req.payload or {}
        items = pl.get("items", [])

        new_items = []
        with engine.begin() as conn:
            for item in items:
                asin = item.get("asin")
                # aggiorna last_seen_at per ASIN target (anche se già visto)
                try:
                    if asin:
                        conn.execute(text("UPDATE target_asins SET last_seen_at=NOW() WHERE asin=:a AND enabled=TRUE"), {"a": asin})
                except:
                    pass

                if not asin:
                    continue

                exists = conn.execute(text("SELECT 1 FROM seen_items WHERE asin=:a"), {"a": asin}).fetchone()
                if not exists:
                    conn.execute(text("INSERT INTO seen_items (asin) VALUES (:a)"), {"a": asin})
                    new_items.append(item)

            if new_items:
                log_event(conn, f"Worker {worker_id} ha trovato {len(new_items)} NUOVI oggetti (su {len(items)} totali)")

        # invio notifiche
        if new_items:
            with engine.begin() as conn:
                token = get_setting(conn, "telegram_bot_token")
                chat = get_setting(conn, "telegram_chat_id")

            for item in new_items:
                asin = item.get("asin", "")
                title = item.get("title", "")
                link = item.get("link", "")
                img = item.get("img", "")

                # Telegram (coda)
                if token and chat:
                    msg = f"<b>{title}</b>\nASIN: <code>{asin}</code>\n{link}"
                    await telegram_queue.put((msg, img or ""))

                # Pushover solo se ASIN target enabled
                with engine.begin() as conn:
                    is_target = conn.execute(
                        text("SELECT 1 FROM target_asins WHERE asin=:a AND enabled=TRUE"),
                        {"a": asin}
                    ).fetchone() is not None

                if is_target:
                    await send_pushover(f"{title}\nASIN: {asin}", url=link, title="VINE TARGET")
                    with engine.begin() as conn:
                        conn.execute(text("UPDATE target_asins SET last_pushover_at=NOW() WHERE asin=:a"), {"a": asin})

        return {"ok": True, "new": len(new_items)}

    return {"ok": True}

# ---------------------------
# TARGET ASIN (PUSHOVER) API
# ---------------------------

class TargetAsinReq(BaseModel):
    asin: str

@app.get("/admin/target-asins")
def list_target_asins(authorization: Optional[str] = Header(None)):
    require_admin(authorization)
    with engine.begin() as conn:
        rows = conn.execute(text("""
            SELECT asin, enabled, last_seen_at, last_pushover_at
            FROM target_asins
            ORDER BY created_at DESC
        """)).fetchall()

    def fmt(ts):
        return ts.isoformat() if ts else None

    return [
        {
            "asin": r.asin,
            "enabled": bool(r.enabled),
            "last_seen": fmt(r.last_seen_at),
            "last_pushover": fmt(r.last_pushover_at),
        }
        for r in rows
    ]

@app.post("/admin/target-asins")
def add_target_asin(req: TargetAsinReq, authorization: Optional[str] = Header(None)):
    require_admin(authorization)
    asin = norm_asin(req.asin)
    with engine.begin() as conn:
        conn.execute(text("""
            INSERT INTO target_asins (asin, enabled)
            VALUES (:a, TRUE)
            ON CONFLICT (asin) DO UPDATE SET enabled=TRUE
        """), {"a": asin})
    return {"ok": True, "asin": asin}

@app.delete("/admin/target-asins/{asin}")
def remove_target_asin(asin: str, authorization: Optional[str] = Header(None)):
    require_admin(authorization)
    asin = norm_asin(asin)
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM target_asins WHERE asin=:a"), {"a": asin})
    return {"ok": True}

@app.get("/admin/target-asins/{asin}")
def status_target_asin(asin: str, authorization: Optional[str] = Header(None)):
    require_admin(authorization)
    asin = norm_asin(asin)
    with engine.begin() as conn:
        r = conn.execute(text("""
            SELECT asin, enabled, last_seen_at, last_pushover_at
            FROM target_asins
            WHERE asin=:a
        """), {"a": asin}).fetchone()

    if not r:
        return {"asin": asin, "enabled": False, "last_seen": None, "last_pushover": None}

    return {
        "asin": r.asin,
        "enabled": bool(r.enabled),
        "last_seen": r.last_seen_at.isoformat() if r.last_seen_at else None,
        "last_pushover": r.last_pushover_at.isoformat() if r.last_pushover_at else None,
    }


# ---------------------------
# WORKERS ADMIN (minimo per UI)
# ---------------------------

class AdminCreateWorkerReq(BaseModel):
    name: str

@app.get("/admin/workers")
def admin_list_workers(authorization: Optional[str] = Header(None)):
    require_admin(authorization)
    with engine.begin() as conn:
        rows = conn.execute(
            text("SELECT id::text, name, enabled, last_seen FROM workers ORDER BY created_at DESC")
        ).fetchall()
    now = datetime.now(timezone.utc)
    cutoff = now - timedelta(seconds=180)
    out = []
    for r in rows:
        last = r.last_seen
        out.append({
            "id": r.id,
            "name": r.name,
            "enabled": r.enabled,
            "last_seen": last.isoformat() if last else None,
            "online": bool(last and last >= cutoff),
        })
    return out

@app.post("/admin/workers/create")
def admin_create_worker(req: AdminCreateWorkerReq, authorization: Optional[str] = Header(None)):
    require_admin(authorization)
    wid = str(uuid.uuid4())
    sec = secrets.token_urlsafe(32)
    code = "WKR-" + secrets.token_hex(3).upper()
    with engine.begin() as conn:
        conn.execute(
            text("INSERT INTO workers (id, name, secret, enabled) VALUES (CAST(:id AS uuid), :name, :sec, TRUE)"),
            {"id": wid, "name": req.name, "sec": sec},
        )
        conn.execute(
            text("INSERT INTO worker_pairings (code, worker_id, expires_at) VALUES (:code, CAST(:wid AS uuid), NOW() + interval '10 minutes')"),
            {"code": code, "wid": wid},
        )
    return {"worker_id": wid, "pair_code": code}

class ToggleWorkerReq(BaseModel):
    id: str
    enabled: bool

@app.post("/admin/workers/toggle")
def admin_toggle_worker(req: ToggleWorkerReq, authorization: Optional[str] = Header(None)):
    require_admin(authorization)
    with engine.begin() as conn:
        conn.execute(
            text("UPDATE workers SET enabled=:en WHERE id=CAST(:id AS uuid)"),
            {"id": req.id, "en": bool(req.enabled)},
        )
    return {"ok": True}

class PairWorkerReq(BaseModel):
    id: str

@app.post("/admin/workers/pair")
def admin_pair_worker(req: PairWorkerReq, authorization: Optional[str] = Header(None)):
    require_admin(authorization)
    code = "WKR-" + secrets.token_hex(3).upper()
    with engine.begin() as conn:
        r = conn.execute(text("SELECT 1 FROM workers WHERE id=CAST(:id AS uuid)"), {"id": req.id}).fetchone()
        if not r:
            raise HTTPException(404, "Worker non trovato")
        conn.execute(
            text("INSERT INTO worker_pairings (code, worker_id, expires_at) VALUES (:code, CAST(:wid AS uuid), NOW() + interval '10 minutes')"),
            {"code": code, "wid": req.id},
        )
    return {"code": code, "expires_at": (now_utc() + timedelta(minutes=10)).isoformat()}