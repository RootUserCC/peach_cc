"""AV01 公开搜索接口：作为有码作品的高速首选元数据来源，并透传 DMM 商品号供直取官方高清封面。"""
from __future__ import annotations

import json
import re
from datetime import datetime, timedelta, timezone

from ..catalog_rules import same_release_code
from ..metadata import identifies_code
from .base import FailureReason, Page, Session, SiteConfig, SiteRecord, SiteSource, SourceFailure, challenge_page

#: 免登录可读，主机间隔 0.5 秒；响应为紧凑 JSON，1 MiB 足够覆盖搜索结果。
AV01 = SiteConfig(
    name="av01",
    label="AV01",
    provider="av01-search",
    base_url="https://www.av01.media",
    domains=("av01.media", "av01.tv", "files.iw01.xyz"),
    stage="official_mirror",
    interval=0.5,
    page_limit=1024 * 1024,
)
SEARCH_PATH = "/api/v1/videos/search?lang=zh-CN"
HEADERS = {"Content-Type": "application/json", "Accept": "application/json"}
JST = timezone(timedelta(hours=9))
_SEARCH_LIMIT = 5
_DMM_CID = re.compile(r"^[a-z0-9_]+$", re.I)


def _text(value: object) -> str:
    if isinstance(value, str):
        return value.strip()
    if isinstance(value, dict):
        return str(value.get("name") or "").strip()
    return ""


def _translated_text(primary: object, translations: object) -> str:
    value = _text(primary)
    if value:
        return value
    if isinstance(translations, dict):
        for key in ("jp", "ja", "cn", "zh-CN", "hk", "tw", "en"):
            candidate = _text(translations.get(key))
            if candidate:
                return candidate
    return ""


def _release_date(value: object) -> str:
    text = str(value or "").strip()
    if not text:
        return ""
    try:
        moment = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return text[:10]
    if moment.tzinfo is None:
        return moment.date().isoformat()
    return moment.astimezone(JST).date().isoformat()


def _runtime_minutes(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    if value <= 0:
        return None
    return round(float(value) / 60.0, 2)


def _performers(raw: object) -> tuple[dict[str, str], ...]:
    if not isinstance(raw, list):
        return ()
    seen: set[str] = set()
    rows: list[dict[str, str]] = []
    for item in raw:
        if not isinstance(item, dict):
            continue
        name = _translated_text(item.get("name"), item.get("name_translations"))
        if not name or name in seen:
            continue
        seen.add(name)
        rows.append({"japanese_name": name})
    return tuple(rows)


def _tags(raw: object) -> tuple[str, ...] | None:
    if raw is None:
        return None
    if not isinstance(raw, list):
        return None
    found: list[str] = []
    for item in raw:
        if isinstance(item, str):
            word = item.strip()
            if word and word not in found:
                found.append(word)
            continue
        if not isinstance(item, dict):
            continue
        primary = _text(item.get("name"))
        translations = item.get("name_translations") if isinstance(item.get("name_translations"), dict) else {}
        cn = _text(translations.get("cn") or translations.get("hk"))
        for word in (primary, cn):
            if word and word not in found:
                found.append(word)
    return tuple(found)


def _matches_code(code: str, item: dict) -> bool:
    dvd_id = _text(item.get("dvd_id"))
    if dvd_id and same_release_code(code, dvd_id):
        return True
    dmm_id = _text(item.get("dmm_id"))
    return bool((dvd_id or dmm_id) and identifies_code(code, {"id": dvd_id, "content_id": dmm_id}))


def _pick_video(code: str, videos: list) -> dict | None:
    candidates = [item for item in videos if isinstance(item, dict) and _matches_code(code, item)]
    if not candidates:
        return None
    # 优先精确命中 dvd_id 且未删减/原版条目的记录。
    candidates.sort(key=lambda item: (
        not same_release_code(code, _text(item.get("dvd_id"))),
        not bool(_text(item.get("dmm_id"))),
        not bool(item.get("actresses")),
    ))
    return candidates[0]


class Av01Source(SiteSource):
    DEFAULT = AV01

    def endpoint(self) -> str:
        return self.config.base_url + SEARCH_PATH

    def work_url(self, item: dict, code: str) -> str:
        video_id = item.get("id")
        slug = _text(item.get("dvd_id")) or code
        if video_id:
            return f"{self.config.base_url}/video/{video_id}/{slug}"
        return self.config.base_url + "/"

    def fetch(self, code: str, *, session: Session) -> Page:
        body = json.dumps({"query": code, "pagination": {"page": 1, "limit": _SEARCH_LIMIT}}).encode("utf-8")
        return session.post(self.endpoint(), config=self.config, body=body, headers=HEADERS)

    def parse(self, page: Page, code: str) -> SiteRecord:
        text = page.text
        try:
            raw = json.loads(page.body)
        except ValueError:
            reason = FailureReason.CLOUDFLARE_CHALLENGE if challenge_page(text) else FailureReason.PARSE_ERROR
            raise SourceFailure(reason, "errors.av01.notWorkJson") from None
        if not isinstance(raw, dict) or not isinstance(raw.get("videos"), list):
            raise SourceFailure(FailureReason.PARSE_ERROR, "errors.av01.notWorkJson")
        item = _pick_video(code, raw["videos"])
        if item is None:
            raise SourceFailure(FailureReason.NOT_FOUND, "errors.av01.notFound")
        dvd_id = _text(item.get("dvd_id")) or code
        dmm_id = _text(item.get("dmm_id")).lower()
        extra: dict[str, object] = {}
        if dmm_id and _DMM_CID.fullmatch(dmm_id):
            extra["content_id"] = dmm_id
        if item.get("id") is not None:
            extra["source_id"] = str(item["id"])
        title = _translated_text(item.get("title"), item.get("title_translations"))
        studio = _translated_text(item.get("maker"), item.get("maker_translations"))
        director = _translated_text(item.get("director"), item.get("director_translations"))
        return SiteRecord(
            source=self.config.name,
            provenance=self.config.provider,
            code=dvd_id,
            source_url=self.work_url(item, dvd_id),
            title=title,
            performers=_performers(item.get("actresses")),
            studio=studio,
            director=director,
            release_date=_release_date(item.get("published_time")),
            runtime=_runtime_minutes(item.get("duration")),
            tags=_tags(item.get("tags")),
            extra=extra,
        )
