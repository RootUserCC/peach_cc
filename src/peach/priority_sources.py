"""Public catalog lookups, synchronous within one movie. Never request players or streams."""

import re, time, threading, json
from collections import Counter
from urllib.parse import urlencode, urlsplit
import logging
from .http import HttpRequest
from .sources.base import Page
from .sources.av01 import Av01Source
from .scraping_access import paused_until, SourceBudgetExhausted
from .processing_control import checkpoint
from .jav_cover_fetch import Candidate, SMALL_MIN_WIDTH, is_cross_product_cover

import os

BASE = "https://www.av01.tv" if os.getenv("PEACH_AV01_DOMAIN") == "av01.tv" else "https://www.av01.media"
ORDER = ("av01", "javdb")
_lock = threading.Lock()
_counts = Counter()
report = None


def note(key):
    with _lock:
        _counts[key] += 1
        if report:
            try:
                report.write_text(json.dumps(dict(_counts)), encoding="ascii")
            except OSError:
                pass


CDN = "https://files.iw01.xyz"


# No signed cover addresses in access logs, diagnostics or on-disk evidence.
class _NoTickets(logging.Filter):
    def filter(self, record):
        return "token_v2=" not in record.getMessage()


for logger in ("httpx", "httpcore.http11", "httpcore.http2"):
    logging.getLogger(logger).addFilter(_NoTickets())


def picture(url, site):
    p = urlsplit(url)
    if site == "av01":
        return bool(re.fullmatch(r"https://files\.iw01\.xyz/covers/[1-9]\d*/800\.webp", url))
    return (
        p.scheme == "https"
        and p.netloc == p.hostname
        and any(
            p.hostname == h or p.hostname.endswith("." + h)
            for h in ("jdbimgs.com", "jdbstatic.com", "javdb.com")
        )
        and re.search(r"\.(?:jpg|jpeg|png|webp)$", p.path, re.I)
    )


def get(provider, url, deadline, image=False, body=None):
    checkpoint("network")
    left = deadline - time.monotonic()
    if left <= 0:
        raise TimeoutError
    headers = {"Accept": "image/*" if image else "application/json"}
    if body:
        headers["Content-Type"] = "application/json"
    if url.startswith(CDN + "/"):
        headers["Origin"] = BASE
    req = HttpRequest("POST" if body else "GET", url, headers, body)
    res = provider.transport(req, min(12, left), (8 if image else 2) * 1024**2)
    if res.status != 200 or (res.url and res.url != url):
        raise ValueError("status or redirect")
    return res.body if image else json.loads(res.body)


def av01(provider, code, deadline):
    if not re.fullmatch(r"[A-Za-z0-9]+(?:[-_][A-Za-z0-9]+)*", code) or not re.search("[0-9]", code):
        return
    body = json.dumps({"query": code, "pagination": {"page": 1, "limit": 20}}).encode()
    result = get(provider, BASE + "/api/v1/videos/search?lang=jp", deadline, body=body)
    rows = [
        v
        for v in result["videos"]
        if v.get("active") is True
        and str(v.get("dvd_id", "")).upper() == code.upper()
        and type(v.get("id")) is int
        and v["id"] > 0
    ]
    if len(rows) != 1:
        return
    v = rows[0]
    identity = str(v["id"])
    # Use the shared parser only after an unambiguous, active exact match.
    page = Page(BASE, json.dumps({"videos": [v]}).encode())
    payload = Av01Source().parse(page, code).payload()
    payload["source_url"] = BASE + "/jp/video/" + identity
    if v.get("cover") is True and v.get("r2_status") in ("COVER_ONLY", "COMPLETE"):
        url = CDN + "/covers/" + identity + "/800.webp"
        payload.update(cover_url=url, cover_urls=[url])
    return payload


def image_bytes(provider, url, site, deadline):
    if site == "av01":
        # Public thumbnail flow used by AV01. A ticket is valid only on the issuing CDN.
        if not picture(url, site):
            raise ValueError("invalid thumbnail")
        geo = get(provider, CDN + "/edge/geo.js?json", deadline)
        if not geo.get("r2_cover"):
            raise ValueError("thumbnail unavailable")
        url += "?" + urlencode({k: geo[k] for k in ("token_v2", "expires", "ip")})
    return get(provider, url, deadline, True)


def lookup(provider, site, code, deadline):
    if paused_until(provider.secrets_root, site):
        note(site + "_cooldown")
        return
    note(site + "_query")
    if site == "av01":
        return av01(provider, code, deadline)
    from .sources.javdb import JavDBSource
    from .sources.base import Session

    return JavDBSource().query(code, session=Session(provider.transport, deadline)).payload()


def install(provider, target, site, payload, deadline, backup):
    from . import cover_review as cr
    from . import jav_poster_crop as crop
    from .cover_artwork import is_user_cover

    if is_user_cover(target) or crop.is_manual(crop.read_sidecar(target)):
        return False
    if site == "javdb" and not provider.watermarked_covers:
        note("javdb_watermark_disabled")
        return False
    url = payload.get("cover_url") or ""
    if not picture(url, site) or is_cross_product_cover(target.stem, url):
        return False
    data = image_bytes(provider, url, site, deadline)
    image = cr._read_image(data)
    if image.width < SMALL_MIN_WIDTH or image.height < 240:
        return False
    if site == "av01":
        import io

        buf = io.BytesIO()
        image.save(buf, "JPEG", quality=95)
        data = buf.getvalue()
    checkpoint()
    return cr.install_better(target, Candidate(site, url, ""), data, image, backup=backup)


def first(
    provider,
    code,
    target,
    deadline,
    *,
    needed=lambda: False,
    accept=lambda *a: None,
    cached=lambda site: None,
    update=lambda **kw: None,
    backup=None,
    allow_db=True,
):
    from .library_processing import _raise_task_failure

    installed = False
    for site in ORDER:
        if not needed() and target is None:
            break
        if site == "javdb" and not allow_db:
            break
        if deadline <= time.monotonic():
            break
        checkpoint()
        update(current_source={"key": site, "label": "AV01" if site == "av01" else "JavDB"})
        payload = cached(site)
        try:
            if payload:
                note(site + "_cache")
            else:
                payload = lookup(provider, site, code, deadline)
            if not payload or str(payload.get("id", "")).upper() != code.upper():
                note(site + "_unavailable")
                continue
        except Exception as exc:
            _raise_task_failure(exc)
            note(site + "_" + type(exc).__name__)
            if isinstance(exc, SourceBudgetExhausted):
                break
            continue
        note(site + "_matched")
        if needed():
            accept(site, payload)
        if target is not None:
            try:
                if install(provider, target, site, payload, deadline, backup):
                    note(site + "_cover")
                    target = None
                    installed = True
            except Exception as exc:
                _raise_task_failure(exc)
                note(site + "_image_" + type(exc).__name__)
    return installed


def feed_picture(root, transport, code, deadline, snapshots):
    """Same caller budget. The feed commits the returned image itself."""
    from types import SimpleNamespace
    from .library_processing import _raise_task_failure
    from .cover_review import _read_image
    import io

    provider = SimpleNamespace(secrets_root=root, transport=transport)
    for site in ORDER:
        try:
            checkpoint()
            row = dict(snapshots).get(site) or lookup(provider, site, code, deadline)
            if not row or str(row.get("id")).upper() != code.upper():
                continue
            # Feed does not opt into watermarked artwork.
            if site == "javdb":
                break
            url = row.get("cover_url") or ""
            if not picture(url, site):
                continue
            image = _read_image(image_bytes(provider, url, site, deadline))
            if image.width < SMALL_MIN_WIDTH or image.height < 240:
                continue
            buf = io.BytesIO()
            image.save(buf, "JPEG", quality=95)
            return Candidate(site, url, ""), image.size, buf.getvalue()
        except Exception as exc:
            _raise_task_failure(exc)
    return None
