#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Облачный сервер карты клиник ДМС с серверным геокодированием Яндекса."""
from __future__ import annotations

import base64
import csv
import json
import os
import threading
import time
from collections import defaultdict, deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

BASE_DIR = Path(__file__).resolve().parent
DATA_FILE = BASE_DIR / "clinics.csv"
HOST = "0.0.0.0"
PORT = int(os.environ.get("PORT", "8000"))
GEOCODER_URL = "https://geocode-maps.yandex.ru/1.x/"
MAPS_JS_KEY = os.environ.get("YANDEX_MAPS_JS_API_KEY", "").strip()
GEOCODER_KEY = os.environ.get("YANDEX_GEOCODER_API_KEY", "").strip()
SITE_USERNAME = os.environ.get("SITE_USERNAME", "").strip()
SITE_PASSWORD = os.environ.get("SITE_PASSWORD", "")
CACHE_FILE = Path(os.environ.get("GEOCODE_CACHE_FILE", str(BASE_DIR / "geocode_cache.json")))


def load_clinics() -> list[dict[str, str]]:
    """Загружает проверенный список клиник из CSV."""
    with DATA_FILE.open("r", encoding="utf-8-sig", newline="") as source:
        reader = csv.DictReader(source, delimiter=";")
        required = {"№", "Организации", "Адрес", "Страницы PDF"}
        if not required.issubset(set(reader.fieldnames or [])):
            raise ValueError("В clinics.csv отсутствуют обязательные столбцы.")
        return [
            {
                "id": str(row["№"]),
                "organization": row["Организации"],
                "address": row["Адрес"],
                "pdf_page": row["Страницы PDF"],
            }
            for row in reader
        ]


CLINICS = load_clinics()
CLINIC_BY_ID = {clinic["id"]: clinic for clinic in CLINICS}
CACHE_LOCK = threading.Lock()
RATE_LOCK = threading.Lock()
RATE_EVENTS: deque[float] = deque()
# One lock per clinic prevents simultaneous visitors from spending duplicate geocoder requests.
CLINIC_LOCKS = {clinic_id: threading.Lock() for clinic_id in CLINIC_BY_ID}


def load_cache() -> dict[str, dict[str, Any]]:
    """Загружает локальный кэш координат, если он существует."""
    try:
        if CACHE_FILE.exists():
            raw = json.loads(CACHE_FILE.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                return {str(key): value for key, value in raw.items() if isinstance(value, dict)}
    except (OSError, json.JSONDecodeError):
        return {}
    return {}


GEOCODE_CACHE = load_cache()


def reserve_geocoder_slot() -> int:
    """Резервирует слот общего лимита: не более 25 запросов за 60 секунд."""
    now = time.monotonic()
    with RATE_LOCK:
        while RATE_EVENTS and now - RATE_EVENTS[0] >= 60:
            RATE_EVENTS.popleft()
        if len(RATE_EVENTS) >= 25:
            return max(1, int(60 - (now - RATE_EVENTS[0])) + 1)
        RATE_EVENTS.append(now)
        return 0


def preload_geocode_cache() -> None:
    """Постепенно заполняет серверный кэш координат без участия браузера."""
    if not GEOCODER_KEY:
        print("Предзагрузка координат пропущена: Geocoder key не настроен.", flush=True)
        return
    total = len(CLINICS)
    for index, clinic in enumerate(CLINICS, start=1):
        clinic_id = clinic["id"]
        with CLINIC_LOCKS[clinic_id]:
            with CACHE_LOCK:
                cached = GEOCODE_CACHE.get(clinic_id)
            if cached and cached.get("found") is True:
                continue
            while True:
                retry_after = reserve_geocoder_slot()
                if not retry_after:
                    break
                time.sleep(retry_after)
            result = geocode(clinic["address"])
            if result.get("found") is True:
                with CACHE_LOCK:
                    GEOCODE_CACHE[clinic_id] = result
                    save_cache()
                print(f"Предзагрузка координат: {index}/{total} — {clinic_id}", flush=True)
            else:
                print(f"Предзагрузка: адрес {clinic_id} не подтверждён: {result.get('reason', 'ошибка')}", flush=True)
            time.sleep(2.5)


def save_cache() -> None:
    """Атомарно сохраняет кэш геокодирования."""
    try:
        CACHE_FILE.parent.mkdir(parents=True, exist_ok=True)
        temporary = CACHE_FILE.with_suffix(".tmp")
        temporary.write_text(json.dumps(GEOCODE_CACHE, ensure_ascii=False), encoding="utf-8")
        temporary.replace(CACHE_FILE)
    except OSError as exc:
        print(f"Предупреждение: не удалось сохранить кэш: {exc}", flush=True)


def geocode(address: str) -> dict[str, Any]:
    """Получает координаты адреса по серверному ключу Геокодера."""
    if not GEOCODER_KEY:
        return {"found": False, "reason": "На сервере не задан YANDEX_GEOCODER_API_KEY"}
    query = urlencode({
        "apikey": GEOCODER_KEY,
        "geocode": address,
        "format": "json",
        "lang": "ru_RU",
        "results": 1,
    })
    request = Request(
        f"{GEOCODER_URL}?{query}",
        headers={"User-Agent": "DMSClinicsMap/2.0"},
        method="GET",
    )
    last_error = "Неизвестная ошибка Геокодера"
    for attempt in range(3):
        try:
            with urlopen(request, timeout=20) as response:
                data = json.loads(response.read().decode("utf-8"))
            members = (
                data.get("response", {})
                .get("GeoObjectCollection", {})
                .get("featureMember", [])
            )
            if not members:
                return {"found": False, "reason": "Адрес не найден"}
            obj = members[0].get("GeoObject", {})
            pos = obj.get("Point", {}).get("pos", "").split()
            if len(pos) != 2:
                return {"found": False, "reason": "В ответе отсутствуют координаты"}
            metadata = obj.get("metaDataProperty", {}).get("GeocoderMetaData", {})
            return {
                "found": True,
                "longitude": float(pos[0]),
                "latitude": float(pos[1]),
                "precision": metadata.get("precision", "unknown"),
                "formatted": metadata.get("Address", {}).get("formatted", ""),
            }
        except HTTPError as exc:
            detail = exc.read().decode("utf-8", errors="replace")[:300]
            last_error = f"Геокодер вернул HTTP {exc.code}: {detail}"
            if exc.code in (400, 401, 403):
                break
        except (URLError, TimeoutError, json.JSONDecodeError, OSError, ValueError) as exc:
            last_error = str(exc)
        if attempt < 2:
            time.sleep(1 + attempt)
    return {"found": False, "reason": last_error}


class Handler(BaseHTTPRequestHandler):
    """HTTP-обработчик сайта, API клиник и защищённого геокодирования."""

    server_version = "DMSClinicsCloud/2.0"

    def log_message(self, fmt: str, *args: Any) -> None:
        print(f"{self.address_string()} - {fmt % args}", flush=True)

    def _send(self, status: int, body: bytes, content_type: str) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "strict-origin-when-cross-origin")
        self.end_headers()
        self.wfile.write(body)

    def _json(self, status: int, payload: dict[str, Any]) -> None:
        self._send(status, json.dumps(payload, ensure_ascii=False).encode("utf-8"), "application/json; charset=utf-8")

    def _authorized(self) -> bool:
        if not SITE_USERNAME and not SITE_PASSWORD:
            return True
        header = self.headers.get("Authorization", "")
        if not header.startswith("Basic "):
            return False
        try:
            decoded = base64.b64decode(header[6:], validate=True).decode("utf-8")
        except (ValueError, UnicodeDecodeError):
            return False
        expected = f"{SITE_USERNAME}:{SITE_PASSWORD}"
        return decoded == expected

    def _require_auth(self) -> bool:
        if self._authorized():
            return True
        self.send_response(401)
        self.send_header("WWW-Authenticate", 'Basic realm="DMS Clinics Map"')
        self.send_header("Content-Length", "0")
        self.end_headers()
        return False

    def _reserve_geocoder_slot(self) -> int:
        """Глобальный лимит экземпляра: не более 25 новых запросов за 60 секунд."""
        return reserve_geocoder_slot()

    def do_HEAD(self) -> None:  # noqa: N802
        """Поддерживает HEAD-запросы балансировщика и внешних проверок."""
        if self.path == "/health":
            with CACHE_LOCK:
                geocoded_count = len(GEOCODE_CACHE)
            body = json.dumps(
                {"status": "ok", "clinic_count": len(CLINICS), "geocoded_count": geocoded_count},
                ensure_ascii=False,
            ).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.end_headers()
            return
        if not self._require_auth():
            return
        if self.path in ("/", "/index.html"):
            body = (BASE_DIR / "index.html").read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.end_headers()
            return
        self.send_response(404)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_GET(self) -> None:  # noqa: N802
        if self.path == "/health":
            with CACHE_LOCK:
                count = len(GEOCODE_CACHE)
            self._json(200, {"status": "ok", "clinic_count": len(CLINICS), "geocoded_count": count})
            return
        if not self._require_auth():
            return
        if self.path in ("/", "/index.html"):
            self._send(200, (BASE_DIR / "index.html").read_bytes(), "text/html; charset=utf-8")
        elif self.path == "/api/clinics":
            self._json(200, {"clinics": CLINICS, "count": len(CLINICS)})
        elif self.path == "/api/locations":
            with CACHE_LOCK:
                results = dict(GEOCODE_CACHE)
            self._json(200, {"results": results, "count": len(results)})
        elif self.path == "/api/config":
            self._json(200, {"maps_js_api_key": MAPS_JS_KEY, "geocoder_ready": bool(GEOCODER_KEY)})
        elif self.path == "/favicon.ico":
            self._send(204, b"", "image/x-icon")
        else:
            self._json(404, {"error": "Маршрут не найден"})

    def do_POST(self) -> None:  # noqa: N802
        if not self._require_auth():
            return
        if self.path != "/api/geocode":
            self._json(404, {"error": "Маршрут не найден"})
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if length <= 0 or length > 2_000:
                self._json(400, {"error": "Некорректный размер запроса"})
                return
            payload = json.loads(self.rfile.read(length).decode("utf-8"))
            clinic_id = str(payload.get("id", ""))
            clinic = CLINIC_BY_ID.get(clinic_id)
            if clinic is None:
                self._json(400, {"error": "Неизвестный идентификатор клиники"})
                return
            # Serialize requests for the same clinic: a second visitor waits for
            # the first lookup and then reuses its confirmed result from cache.
            with CLINIC_LOCKS[clinic_id]:
                with CACHE_LOCK:
                    cached = GEOCODE_CACHE.get(clinic_id)
                if cached is not None and cached.get("found") is True:
                    self._json(200, cached)
                    return
                retry_after = self._reserve_geocoder_slot()
                if retry_after:
                    self._json(429, {
                        "error": "Достигнут общий лимит геокодирования. Запрос будет автоматически повторён.",
                        "retry_after": retry_after,
                    })
                    return
                result = geocode(clinic["address"])
                # Persist only confirmed coordinates. Transient errors remain retryable.
                if result.get("found") is True:
                    with CACHE_LOCK:
                        GEOCODE_CACHE[clinic_id] = result
                        save_cache()
                self._json(200, result)
        except (ValueError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            self._json(400, {"error": f"Некорректные входные данные: {exc}"})
        except (BrokenPipeError, ConnectionResetError):
            return
        except Exception as exc:  # noqa: BLE001
            self._json(500, {"error": f"Внутренняя ошибка сервера: {exc}"})


def main() -> None:
    """Запускает сервер на сетевом интерфейсе облачного контейнера."""
    if not MAPS_JS_KEY:
        print("ПРЕДУПРЕЖДЕНИЕ: не задан YANDEX_MAPS_JS_API_KEY", flush=True)
    if not GEOCODER_KEY:
        print("ПРЕДУПРЕЖДЕНИЕ: не задан YANDEX_GEOCODER_API_KEY", flush=True)
    if bool(SITE_USERNAME) != bool(SITE_PASSWORD):
        raise SystemExit("SITE_USERNAME и SITE_PASSWORD должны быть заданы вместе.")
    print(f"DMS Clinics Cloud: загружено {len(CLINICS)} адресов; порт {PORT}", flush=True)
    if GEOCODER_KEY:
        threading.Thread(target=preload_geocode_cache, name="geocode-preloader", daemon=True).start()
    ThreadingHTTPServer((HOST, PORT), Handler).serve_forever()


if __name__ == "__main__":
    main()

