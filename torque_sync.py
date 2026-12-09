"""Fila persistente de ciclos; comunicação direta com Supabase, sem service_role."""
import json
import base64
import math
import os
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
import urllib.request
import urllib.error
import ssl
import certifi

class TorqueSync:
    def __init__(self, folder, config_file, notify):
        self.folder = Path(folder) / "fila_supabase_torque"
        self.folder.mkdir(parents=True, exist_ok=True)
        self.notify = notify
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
        # Only a public publishable/anon key is permitted in this APK.
        self.legacy_anon = False
        if not self.key.startswith('sb_publishable_'):
            try:
                part = self.key.split('.')[1]
                claims = json.loads(base64.urlsafe_b64decode(part + '=' * (-len(part) % 4)))
                self.legacy_anon = claims.get('role') == 'anon'
            except Exception:
                pass
            if not self.legacy_anon:
                self.key = ''
        if not self.url.startswith('https://') or not self.key:
            self.url = ''
        threading.Thread(target=self.run, daemon=True).start()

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

    def request(self, path, body):
        headers = {"apikey": self.key, "Content-Type":"application/json", "Accept":"application/json"}
        if self.legacy_anon:
            headers["Authorization"] = "Bearer " + self.key
        req = urllib.request.Request(self.url + path, data=json.dumps(body).encode("utf-8"), headers=headers, method="POST")
        # Não encaminhar credenciais para redirecionamentos.
        class NoRedirect(urllib.request.HTTPRedirectHandler):
            def redirect_request(self, req, fp, code, msg, headers, newurl):
                return None
        # Android Python may lack the system CA bundle. Use packaged public CAs.
        context = ssl.create_default_context(cafile=certifi.where())
        https = urllib.request.HTTPSHandler(context=context)
        with urllib.request.build_opener(NoRedirect(), https).open(req, timeout=20) as response:
            return json.loads(response.read())

    def run(self):
        while True:
            self.wake.wait(10)
            self.wake.clear()
            paths = sorted(self.folder.glob("*.json"))
            if not self.url:
                self.notify("SUPABASE: URL ou chave publica invalida | fila: %d" % len(paths))
                continue
            for path in paths:
                try:
                    payload = json.loads(path.read_text(encoding="utf-8"))
                    result = self.request("/rest/v1/rpc/registrar_torque_mola_apk", payload)
                    if type(result) is not int or result <= 0:
                        raise ValueError("Resposta sem ID confirmado")
                    path.unlink()
                    self.notify("SUPABASE: serie %s sincronizada | ID %s | fila: %d" % (payload["p_numero_serie"], result, len(list(self.folder.glob("*.json")))))
                except urllib.error.HTTPError as e:
                    try:
                        error = json.loads(e.read(8192))
                        code = str(error.get("code", ""))[:32]
                    except Exception:
                        code = ""
                    self.notify("SUPABASE: HTTP %s %s | fila: %d" % (e.code, code, len(list(self.folder.glob("*.json")))))
                    if e.code in (401, 403, 404, 429) or e.code >= 500:
                        break
                except (urllib.error.URLError, TimeoutError, OSError) as e:
                    reason = getattr(e, "reason", e)
                    if isinstance(reason, ssl.SSLCertVerificationError):
                        detail = str(reason.verify_message)[:150]
                        self.notify("SUPABASE: SSL %s (%s) | fila: %d" % (reason.verify_code, detail, len(list(self.folder.glob("*.json")))))
                    else:
                        self.notify("SUPABASE: falha de conexao (%s) | fila: %d" % (type(reason).__name__, len(list(self.folder.glob("*.json")))))
                    break
                except Exception as e:
                    self.notify("SUPABASE: ciclo pendente (%s) | fila: %d" % (type(e).__name__, len(list(self.folder.glob("*.json")))))
