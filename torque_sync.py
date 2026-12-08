"""Fila persistente de ciclos; comunicação direta com Supabase, sem service_role."""
import json
import math
import os
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
import urllib.request
import urllib.error

class TorqueSync:
    def __init__(self, folder, config_file, notify):
        self.folder = Path(folder) / "fila_supabase_torque"
        self.folder.mkdir(parents=True, exist_ok=True)
        self.notify = notify
        self.credentials = None
        self.token = None
        self.refresh_token = None
        self.session_file = self.folder / "session.refresh"
        try:
            self.refresh_token = self.session_file.read_text(encoding="utf-8").strip() or None
        except OSError:
            pass
        self.lock = threading.Lock()
        self.wake = threading.Event()
        cfg = {}
        path = Path(config_file)
        if path.exists():
            for line in path.read_text(encoding="utf-8").splitlines():
                if "=" in line:
                    k, v = line.split("=", 1)
                    cfg[k.strip()] = v.strip()
        self.url = cfg.get("SUPABASE_URL", "").rstrip("/")
        self.key = cfg.get("SUPABASE_KEY", "")
        if not self.url.startswith("https://") or not self.key:
            self.url = ""
        threading.Thread(target=self.run, daemon=True).start()

    def login(self, email, password):
        with self.lock:
            self.credentials = (email.strip().lower(), password)
            self.token = None
            self.refresh_token = None
            self.session_file.unlink(missing_ok=True)
        self.wake.set()

    def _save_session(self, result):
        refresh = result.get("refresh_token")
        if not refresh:
            raise ValueError("Sessao sem token de renovacao")
        tmp = self.session_file.with_suffix(".tmp")
        fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(refresh)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.session_file)
        self.refresh_token = refresh
        self.token = result["access_token"]
        self.credentials = None

    def enqueue(self, serie, pontos, tentativas, ciclo_id):
        payload = {"p_ciclo_id": ciclo_id, "p_numero_serie": serie,
                   "p_realizado_em": datetime.now(timezone.utc).isoformat(),
                   "p_dados_torque": {"equipamento": "PF6000", "status": "OK",
                                     "pontos": pontos, "tentativas": tentativas}}
        for i in range(1,9):
            p = pontos["P"+str(i)]
            if p["status"] != "OK" or not isinstance(p["torque"], (float,int)) or not math.isfinite(p["torque"]) or p["torque"] <= 0:
                raise ValueError("Ciclo incompleto ou torque invalido.")
        path = self.folder / (ciclo_id + ".json")
        if not path.exists():
            tmp = path.with_suffix(".tmp")
            with tmp.open("w", encoding="utf-8") as f:
                json.dump(payload, f, ensure_ascii=False, allow_nan=False, default=str)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, path)
        self.wake.set()

    def request(self, path, body, token=None):
        headers = {"apikey": self.key, "Content-Type":"application/json", "Accept":"application/json"}
        if token:
            headers["Authorization"] = "Bearer " + token
        req = urllib.request.Request(self.url + path, data=json.dumps(body).encode("utf-8"), headers=headers, method="POST")
        # Não encaminhar credenciais para redirecionamentos.
        class NoRedirect(urllib.request.HTTPRedirectHandler):
            def redirect_request(self, req, fp, code, msg, headers, newurl):
                return None
        with urllib.request.build_opener(NoRedirect()).open(req, timeout=20) as response:
            return json.loads(response.read())

    def run(self):
        while True:
            self.wake.wait(10)
            self.wake.clear()
            paths = sorted(self.folder.glob("*.json"))
            if not self.url:
                self.notify("SUPABASE: configuracao ausente | fila: %d" % len(paths))
                continue
            with self.lock:
                creds, token, refresh = self.credentials, self.token, self.refresh_token
            if not creds and not refresh:
                if paths:
                    self.notify("SUPABASE: configure a conta em CONFIG | fila: %d" % len(paths))
                continue
            if not paths and not creds:
                continue
            try:
                if not token:
                    if creds:
                        result = self.request("/auth/v1/token?grant_type=password", {"email":creds[0],"password":creds[1]})
                    else:
                        result = self.request("/auth/v1/token?grant_type=refresh_token", {"refresh_token":refresh})
                    with self.lock:
                        if self.credentials != creds or self.refresh_token != refresh:
                            continue
                        self._save_session(result)
                        token = self.token
                        creds, refresh = self.credentials, self.refresh_token
                    self.notify("SUPABASE: sessao autenticada")
                for path in paths:
                    with self.lock:
                        if self.credentials != creds or self.refresh_token != refresh:
                            break
                    payload = json.loads(path.read_text(encoding="utf-8"))
                    try:
                        result = self.request("/rest/v1/rpc/registrar_torque_mola_apk", payload, token)
                        if not isinstance(result, int) or result <= 0:
                            raise ValueError("Resposta sem ID confirmado")
                        path.unlink()
                        self.notify("SUPABASE: serie %s sincronizada | ID %s" % (payload["p_numero_serie"], result))
                    except urllib.error.HTTPError as e:
                        if e.code in (401,403):
                            raise
                        self.notify("SUPABASE: ciclo pendente (HTTP %s) | %s" % (e.code, payload["p_numero_serie"]))
                    except Exception:
                        self.notify("SUPABASE: envio pendente, nova tentativa automatica")
                        break
            except urllib.error.HTTPError as e:
                with self.lock:
                    if self.credentials == creds and self.refresh_token == refresh:
                        self.token = None
                self.notify("SUPABASE: acesso ou sessao recusada (HTTP %s) | fila: %d" % (e.code,len(paths)))
            except Exception:
                self.notify("SUPABASE: indisponivel | fila: %d" % len(paths))
