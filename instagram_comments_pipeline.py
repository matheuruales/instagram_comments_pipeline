#!/usr/bin/env python3
"""Instagram posts/comments pipeline using two Apify actors.

Flow:
1) Fetch recent posts from perfectscrape/mass-instagram-profile-posts-scraper.
2) Select the 5 most recent video posts with >100 comments.
3) For each selected post (sequentially), scrape all comments from apify/instagram-comment-scraper.
4) Flatten and deduplicate comments.
5) Save two structured CSV files (posts + comments).
"""

from __future__ import annotations

import csv
import json
import os
import re
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple

import requests

try:
    from dotenv import load_dotenv
except ImportError:  # pragma: no cover
    def load_dotenv(*_args: Any, **_kwargs: Any) -> bool:
        return False

try:  # Optional: authenticated Instagram comments via local browser session.
    import instaloader
except ImportError:  # pragma: no cover
    instaloader = None  # type: ignore[assignment]

try:  # Optional: read Instagram cookies from local browser (Chrome/Brave/etc.).
    import browser_cookie3
except ImportError:  # pragma: no cover
    browser_cookie3 = None  # type: ignore[assignment]


TRUE_VALUES = {"1", "true", "yes", "y", "on"}
TARGET_VIDEO_POSTS = 5
MIN_VIDEO_COMMENTS = 100
MIN_POSTS_SCAN_LIMIT = 100
FALLBACK_ACTOR_POSTS_PROFILE = "instagram-scraper/instagram-profile-scraper"

EXCEL_TEXT_COLUMNS = {
    "publication_id",
    "post_id",
    "comment_id",
    "comment_post_id",
    "comment_created_timestamp",
}

POSTS_COLUMNS = [
    "run_timestamp_utc",
    "row_status",
    "source_profile_input",
    "source_profile_username",
    "post_sequence",
    "publication_id",
    "post_shortcode",
    "post_url",
    "post_target_url",
    "post_type",
    "post_published_at",
    "post_published_timestamp",
    "post_author_username",
    "post_author_profile_url",
    "post_author_verified",
    "post_likes",
    "post_comments_count_api1",
    "post_video_count",
    "post_image_count",
    "post_thumbnail_url",
    "post_media_urls_json",
    "post_scraper_id",
    "comments_scraped",
    "content",
]

COMMENTS_COLUMNS = [
    "run_timestamp_utc",
    "row_status",
    "source_profile_input",
    "source_profile_username",
    "post_sequence",
    "publication_id",
    "post_url",
    "comment_id",
    "comment_created_at",
    "comment_created_timestamp",
    "comment_text",
    "comment_url",
    "comment_likes",
    "comment_replies",
    "comment_reactions_total",
    "comment_reactions_json",
    "comment_actor_id",
    "comment_actor_username",
    "comment_actor_profile_url",
    "comment_actor_verified",
    "comment_actor_picture_url",
    "comment_source",
]


class PipelineError(Exception):
    """Raised for non-recoverable pipeline configuration and data errors."""


class RetryableApiError(Exception):
    """Raised when HTTP call should be retried."""


class InstaloaderPartialCommentsError(Exception):
    """Raised when instaloader fails mid-iteration after collecting partial comments."""

    def __init__(
        self,
        message: str,
        partial_comments: List[Dict[str, Any]],
        expected_total: Optional[int],
        original_exc: Exception,
    ) -> None:
        super().__init__(message)
        self.partial_comments = partial_comments
        self.expected_total = expected_total
        self.original_exc = original_exc


@dataclass
class InstagramCommentsAuthClient:
    loader: Any
    source: str
    username: str


@dataclass
class Config:
    apify_token: str
    profile_input: str
    posts_limit: int
    include_empty_post_rows: bool
    delay_between_posts_seconds: float
    timeout_seconds: int
    retry_attempts: int
    retry_backoff_seconds: float
    output_posts_csv: Path
    output_comments_csv: Path
    raw_output_dir: Path
    actor_posts: str
    actor_comments: str


def parse_bool(value: Optional[str], default: bool) -> bool:
    if value is None:
        return default
    return value.strip().lower() in TRUE_VALUES


def parse_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return int(raw)
    except ValueError as exc:
        raise PipelineError(f"La variable {name} debe ser un entero. Valor actual: {raw}") from exc


def parse_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return float(raw)
    except ValueError as exc:
        raise PipelineError(f"La variable {name} debe ser numérica. Valor actual: {raw}") from exc


def load_config() -> Config:
    load_dotenv()

    apify_token = os.getenv("APIFY_TOKEN", "").strip()
    profile_input = (
        os.getenv("INSTAGRAM_PROFILE_URL")
        or os.getenv("INSTAGRAM_USERNAME")
        or os.getenv("LINKEDIN_PROFILE_URL")
        or ""
    ).strip()

    if not apify_token:
        raise PipelineError("Falta APIFY_TOKEN en el .env")
    if not profile_input:
        raise PipelineError("Falta INSTAGRAM_PROFILE_URL o INSTAGRAM_USERNAME en el .env")

    output_posts_csv = Path(
        os.getenv("OUTPUT_POSTS_CSV", os.getenv("OUTPUT_CSV", "output/instagram_posts_summary.csv"))
    ).expanduser()
    output_comments_csv = Path(
        os.getenv("OUTPUT_COMMENTS_CSV", "output/instagram_comments.csv")
    ).expanduser()
    raw_output_dir = Path(os.getenv("RAW_OUTPUT_DIR", "output/raw")).expanduser()

    actor_posts_raw = os.getenv("APIFY_ACTOR_POSTS", "").strip()
    actor_comments_raw = os.getenv("APIFY_ACTOR_COMMENTS", "").strip()

    # Migrate old LinkedIn defaults automatically if .env still has legacy values.
    actor_posts = (
        "perfectscrape/mass-instagram-profile-posts-scraper"
        if actor_posts_raw in ("", "apimaestro/linkedin-profile-posts")
        else actor_posts_raw
    )
    actor_comments = (
        "apify/instagram-comment-scraper"
        if actor_comments_raw in ("", "harvestapi/linkedin-profile-posts")
        else actor_comments_raw
    )

    return Config(
        apify_token=apify_token,
        profile_input=profile_input,
        posts_limit=parse_int("POSTS_LIMIT", 5),
        include_empty_post_rows=parse_bool(os.getenv("INCLUDE_EMPTY_POST_ROWS"), False),
        delay_between_posts_seconds=parse_float("DELAY_BETWEEN_POSTS_SECONDS", 2.0),
        timeout_seconds=parse_int("APIFY_TIMEOUT_SECONDS", 600),
        retry_attempts=parse_int("RETRY_ATTEMPTS", 3),
        retry_backoff_seconds=parse_float("RETRY_BACKOFF_SECONDS", 2.0),
        output_posts_csv=output_posts_csv,
        output_comments_csv=output_comments_csv,
        raw_output_dir=raw_output_dir,
        actor_posts=actor_posts,
        actor_comments=actor_comments,
    )


def actor_to_path(actor_id: str) -> str:
    return actor_id.replace("/", "~")


def now_utc_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def to_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def safe_dict(value: Any) -> Dict[str, Any]:
    return value if isinstance(value, dict) else {}


def safe_list(value: Any) -> List[Any]:
    return value if isinstance(value, list) else []


def response_items(response_json: Any) -> List[Dict[str, Any]]:
    if isinstance(response_json, list):
        return [item for item in response_json if isinstance(item, dict)]
    if isinstance(response_json, dict):
        items = response_json.get("items")
        if isinstance(items, list):
            return [item for item in items if isinstance(item, dict)]
    raise PipelineError("La respuesta de Apify no tiene el formato esperado (lista de objetos).")


def load_json_list(path: Path) -> List[Dict[str, Any]]:
    if not path.exists():
        return []
    try:
        with path.open("r", encoding="utf-8") as f:
            data = json.load(f)
    except (json.JSONDecodeError, OSError):
        return []
    return response_items(data) if isinstance(data, (dict, list)) else []


def save_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)


def safe_file_token(value: str) -> str:
    token = re.sub(r"[^A-Za-z0-9._-]+", "_", value).strip("_")
    return token or "unknown"


def load_cached_api2_items(raw_dir: Path, index: int, post_id: str) -> List[Dict[str, Any]]:
    direct = raw_dir / f"post_{index}_{safe_file_token(post_id)}_api2.json"
    items = load_json_list(direct)
    if items:
        return items

    return []


def run_actor_sync_get_dataset_items(
    session: requests.Session,
    cfg: Config,
    actor_id: str,
    payload: Dict[str, Any],
) -> List[Dict[str, Any]]:
    url = f"https://api.apify.com/v2/acts/{actor_to_path(actor_id)}/run-sync-get-dataset-items"
    params = {"token": cfg.apify_token}

    for attempt in range(1, cfg.retry_attempts + 1):
        try:
            response = session.post(url, params=params, json=payload, timeout=cfg.timeout_seconds)

            if response.status_code == 429 or response.status_code >= 500:
                raise RetryableApiError(f"HTTP {response.status_code}: {response.text[:300]}")

            response.raise_for_status()
            return response_items(response.json())
        except (requests.RequestException, RetryableApiError, PipelineError) as exc:
            if attempt >= cfg.retry_attempts:
                raise
            wait_s = cfg.retry_backoff_seconds * (2 ** (attempt - 1))
            print(
                f"[WARN] Falló intento {attempt}/{cfg.retry_attempts} para actor {actor_id}: {exc}. Reintentando en {wait_s:.1f}s",
                file=sys.stderr,
            )
            time.sleep(wait_s)

    raise PipelineError("No se pudo ejecutar el actor después de varios reintentos.")


def extract_profile_username(profile_input: str) -> str:
    text = profile_input.strip()
    if "instagram.com" in text:
        match = re.search(r"instagram\.com/([^/?#]+)/?", text, flags=re.IGNORECASE)
        if match:
            return match.group(1).strip()
    return text.lstrip("@").split("/")[0].split("?")[0].strip()


def parse_human_datetime_to_timestamp(value: str) -> str:
    raw = value.strip()
    if not raw:
        return ""

    formats = [
        "%d %b %Y, %I:%M:%S %p",
        "%Y-%m-%dT%H:%M:%S.%fZ",
        "%Y-%m-%dT%H:%M:%SZ",
        "%Y-%m-%d %H:%M:%S",
    ]
    for fmt in formats:
        try:
            dt = datetime.strptime(raw, fmt)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return str(int(dt.timestamp() * 1000))
        except ValueError:
            continue

    try:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return str(int(dt.timestamp() * 1000))
    except ValueError:
        return ""


def parse_comment_timestamp(value: Any) -> str:
    if isinstance(value, (int, float)):
        n = int(value)
        if n > 10**12:
            return str(n)
        return str(n * 1000)
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return ""
        if re.fullmatch(r"\d{10,13}", text):
            n = int(text)
            if n < 10**12:
                n *= 1000
            return str(n)
        return parse_human_datetime_to_timestamp(text)
    return ""


def timestamp_to_iso_utc(value: Any) -> str:
    ts = parse_comment_timestamp(value)
    if not ts:
        return ""
    try:
        ms = int(ts)
    except ValueError:
        return ""
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).replace(microsecond=0).isoformat()


def parse_count_metric(value: Any) -> Optional[int]:
    if value in (None, ""):
        return None
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, (int, float)):
        return int(value)

    text = str(value).strip().lower()
    if not text:
        return None

    compact = text.replace(",", "").replace(" ", "")
    metric_match = re.search(r"(\d+(?:\.\d+)?)([km])\b", compact)
    if metric_match:
        base = float(metric_match.group(1))
        suffix = metric_match.group(2)
        factor = 1_000 if suffix == "k" else 1_000_000
        return int(base * factor)

    digits = re.sub(r"\D", "", text)
    if digits:
        return int(digits)
    return None


def extract_post_published_timestamp_ms(post: Dict[str, Any]) -> Optional[int]:
    for key in ("posted", "publishedAt", "createdAt", "timestamp", "takenAtTimestamp", "taken_at_timestamp"):
        ts = parse_comment_timestamp(post.get(key))
        if ts:
            try:
                return int(ts)
            except ValueError:
                continue
    return None


def is_video_post(post: Dict[str, Any]) -> bool:
    if safe_list(post.get("video_links")):
        return True

    for key in ("isVideo", "is_video"):
        value = post.get(key)
        if isinstance(value, bool) and value:
            return True
        if isinstance(value, str) and value.strip().lower() in TRUE_VALUES:
            return True

    media_type = str(post.get("media_type") or post.get("type") or "").strip().lower()
    if "video" in media_type:
        return True

    return False


def select_target_video_posts(posts: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    candidates = []
    all_have_timestamps = True

    for original_index, post in enumerate(posts):
        if not is_video_post(post):
            continue

        comments_count = parse_count_metric(post.get("comments"))
        if comments_count is None or comments_count <= MIN_VIDEO_COMMENTS:
            continue

        published_ts = extract_post_published_timestamp_ms(post)
        if published_ts is None:
            all_have_timestamps = False

        candidates.append(
            {
                "post": post,
                "original_index": original_index,
                "published_ts": published_ts,
                "comments_count": comments_count,
            }
        )

    if all_have_timestamps and candidates:
        candidates.sort(key=lambda item: int(item["published_ts"] or 0), reverse=True)
    else:
        candidates.sort(key=lambda item: int(item["original_index"]))

    return [item["post"] for item in candidates[:TARGET_VIDEO_POSTS]]


def load_browser_instagram_session(browser_name: str) -> Tuple[Optional[Dict[str, str]], str]:
    if browser_cookie3 is None:
        return None, "browser_cookie3 no instalado"

    browser_fn = getattr(browser_cookie3, browser_name, None)
    if browser_fn is None:
        return None, f"browser_cookie3 no soporta el navegador '{browser_name}'"

    try:
        cookiejar = browser_fn(domain_name="instagram.com")
    except Exception as exc:  # pragma: no cover - depends on local browser/keychain
        return None, f"no se pudieron leer cookies de {browser_name}: {exc}"

    session = {cookie.name: cookie.value for cookie in cookiejar}
    if "sessionid" not in session or "csrftoken" not in session:
        return None, f"cookies de {browser_name} sin sessionid/csrftoken de Instagram"

    return session, f"{browser_name}_cookies"


def build_instaloader_auth_client() -> Optional[InstagramCommentsAuthClient]:
    if instaloader is None:
        print("[WARN] instaloader no está instalado. Se usará scraper de comentarios de Apify.")
        return None

    browser_name = os.getenv("INSTAGRAM_COOKIE_BROWSER", "chrome").strip().lower() or "chrome"
    session, source = load_browser_instagram_session(browser_name)
    if not session:
        print(
            f"[WARN] No se pudo cargar sesión local de Instagram ({source}). "
            "Se usará scraper de comentarios de Apify."
        )
        return None

    try:
        # Force GraphQL pagination even for posts with >50 comments. The iphone endpoint often fails.
        instaloader.NodeIterator.page_length = staticmethod(lambda: 10000)  # type: ignore[attr-defined]
        # Increase GraphQL page size to reduce request count / rate-limit risk.
        instaloader.NodeIterator._graphql_page_length = 50  # type: ignore[attr-defined]

        loader = instaloader.Instaloader(
            download_pictures=False,
            download_videos=False,
            download_video_thumbnails=False,
            download_comments=False,
            save_metadata=False,
            quiet=True,
        )
        provisional_username = str(session.get("ds_user_id") or "instagram").strip()
        loader.context.load_session(provisional_username, session)
        actual_username = loader.context.test_login()
        if actual_username:
            loader.context.load_session(actual_username, session)

        if not loader.context.is_logged_in:
            print("[WARN] Se cargaron cookies pero Instaloader no quedó autenticado. Se usará Apify.")
            return None

        print(
            f"[INFO] Comentarios autenticados con sesión local de Instagram ({source}) "
            f"como @{loader.context.username}"
        )
        return InstagramCommentsAuthClient(
            loader=loader,
            source=source,
            username=str(loader.context.username or ""),
        )
    except Exception as exc:
        print(
            f"[WARN] Falló la inicialización de Instaloader con cookies locales ({source}): {exc}. "
            "Se usará scraper de comentarios de Apify."
        )
        return None


def _dt_to_iso_and_ms(value: Any) -> Tuple[str, str]:
    if value is None:
        return "", ""
    if isinstance(value, datetime):
        dt = value
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        else:
            dt = dt.astimezone(timezone.utc)
        return dt.replace(microsecond=0).isoformat(), str(int(dt.timestamp() * 1000))
    return "", ""


def is_instaloader_transient_error(exc: Exception) -> bool:
    text = str(exc).lower()
    transient_markers = [
        "please wait a few minutes",
        " 572 ",
        "status 572",
        "too many requests",
        "timed out",
        "connection reset",
    ]
    return any(marker in text for marker in transient_markers)


def _instaloader_owner_fields(owner: Any) -> Dict[str, Any]:
    username = ""
    owner_id = ""
    try:
        username = str(getattr(owner, "username", "") or "").strip()
    except Exception:
        username = ""
    try:
        raw_id = getattr(owner, "userid", "")
        owner_id = str(raw_id or "").strip()
    except Exception:
        owner_id = ""

    profile_url = f"https://www.instagram.com/{username}/" if username else ""
    return {
        "comment_actor_id": owner_id,
        "comment_actor_username": username,
        "comment_actor_profile_url": profile_url,
        "comment_actor_verified": "",
        "comment_actor_picture_url": "",
    }


def _instaloader_comment_row(
    *,
    comment_id: Any,
    created_at: Any,
    text: str,
    likes_count: Any,
    replies_count: Any,
    owner: Any,
    post_id: str,
    post_url: str,
    source: str,
) -> Dict[str, Any]:
    created_iso, created_ms = _dt_to_iso_and_ms(created_at)
    try:
        likes_int = int(likes_count or 0)
    except (TypeError, ValueError):
        likes_int = 0
    try:
        replies_int = int(replies_count or 0)
    except (TypeError, ValueError):
        replies_int = 0

    cid = str(comment_id or "").strip()
    owner_fields = _instaloader_owner_fields(owner)
    return {
        "comment_source": source,
        "comment_id": cid,
        "comment_post_id": post_id,
        "comment_url": f"{post_url}?comment_id={cid}" if post_url and cid else "",
        "comment_created_at": created_iso,
        "comment_created_timestamp": created_ms,
        "comment_text": (text or "").strip(),
        "comment_likes": likes_int,
        "comment_replies": replies_int,
        "comment_reactions_total": likes_int,
        "comment_reactions_json": to_json([{"type": "LIKE", "count": likes_int}] if likes_int else []),
        **owner_fields,
    }


def scrape_all_comments_with_instaloader(
    auth_client: InstagramCommentsAuthClient,
    post_context: Dict[str, Any],
) -> Tuple[List[Dict[str, Any]], Optional[int]]:
    if instaloader is None:
        return [], None

    shortcode = str(post_context.get("post_shortcode") or "").strip()
    if not shortcode:
        raise PipelineError("Instaloader requiere post_shortcode para extraer comentarios.")

    post_url = str(post_context.get("post_url") or "")
    post_id = str(post_context.get("post_id") or "")
    include_replies = parse_bool(os.getenv("INSTAGRAM_INCLUDE_REPLIES"), False)
    count_label = "comentarios+replies" if include_replies else "comentarios"

    ig_post = instaloader.Post.from_shortcode(auth_client.loader.context, shortcode)
    expected_total = None
    try:
        expected_total = int(getattr(ig_post, "comments", 0))
    except Exception:
        expected_total = None

    comments_map: Dict[str, Dict[str, Any]] = {}
    def normalized_key(row: Dict[str, Any]) -> str:
        cid = str(row.get("comment_id") or "").strip()
        if cid:
            return f"id::{cid}"
        return (
            "norm::"
            f"{row.get('comment_actor_id','')}|{row.get('comment_created_timestamp','')}|"
            f"{str(row.get('comment_text',''))[:80]}"
        )

    try:
        for parent in ig_post.get_comments():
            answers_iter = []
            if include_replies:
                try:
                    answers_iter = list(parent.answers)
                except Exception as exc:
                    print(f"[WARN] No se pudieron extraer replies de comentario {getattr(parent, 'id', '')}: {exc}")
                    answers_iter = []

            parent_row = _instaloader_comment_row(
                comment_id=getattr(parent, "id", ""),
                created_at=getattr(parent, "created_at_utc", None),
                text=str(getattr(parent, "text", "") or ""),
                likes_count=getattr(parent, "likes_count", 0),
                replies_count=len(answers_iter) if include_replies else "",
                owner=getattr(parent, "owner", None),
                post_id=post_id,
                post_url=post_url,
                source="instaloader_comment",
            )
            key = normalized_key(parent_row)
            comments_map[key] = merge_richer(comments_map[key], parent_row) if key in comments_map else parent_row

            if include_replies:
                for answer in answers_iter:
                    reply_row = _instaloader_comment_row(
                        comment_id=getattr(answer, "id", ""),
                        created_at=getattr(answer, "created_at_utc", None),
                        text=str(getattr(answer, "text", "") or ""),
                        likes_count=getattr(answer, "likes_count", 0),
                        replies_count=0,
                        owner=getattr(answer, "owner", None),
                        post_id=post_id,
                        post_url=post_url,
                        source="instaloader_reply",
                    )
                    reply_key = normalized_key(reply_row)
                    comments_map[reply_key] = (
                        merge_richer(comments_map[reply_key], reply_row)
                        if reply_key in comments_map
                        else reply_row
                    )

            total_now = len(comments_map)
            if total_now % 100 == 0:
                if expected_total is not None:
                    print(
                        f"[INFO] @{auth_client.username} / {shortcode}: {total_now} {count_label} "
                        f"(esperados IG: {expected_total})"
                    )
                else:
                    print(f"[INFO] @{auth_client.username} / {shortcode}: {total_now} {count_label}")
    except Exception as exc:
        raise InstaloaderPartialCommentsError(
            f"Instaloader interrumpido tras {len(comments_map)} {count_label}: {exc}",
            partial_comments=list(comments_map.values()),
            expected_total=expected_total,
            original_exc=exc,
        ) from exc

    return list(comments_map.values()), expected_total


def normalize_fallback_profile_scraper_posts(
    profile_items: List[Dict[str, Any]],
    source_profile_username: str,
) -> List[Dict[str, Any]]:
    normalized: List[Dict[str, Any]] = []

    for profile in profile_items:
        profile_username = str(profile.get("username") or source_profile_username or "").strip()
        profile_verified = profile.get("is_verified", "")
        raw_posts = profile.get("latest_posts")
        if not isinstance(raw_posts, list):
            continue

        for post in raw_posts:
            if not isinstance(post, dict):
                continue

            shortcode = str(post.get("shortcode") or "").strip()
            post_url = str(post.get("url") or post.get("link") or "").strip()
            if not post_url and shortcode:
                post_url = f"https://www.instagram.com/p/{shortcode}/"

            video_url = str(post.get("video_url") or "").strip()
            display_url = str(post.get("display_url") or "").strip()
            comments_count = post.get("comment_count", "")
            likes_count = post.get("like_count", "")
            taken_at = post.get("taken_at_timestamp")

            normalized.append(
                {
                    "id": str(post.get("id") or "").strip(),
                    "shortcode": shortcode,
                    "url": post_url,
                    "posted": timestamp_to_iso_utc(taken_at),
                    "taken_at_timestamp": taken_at,
                    "account_username": profile_username,
                    "account_verified": profile_verified,
                    "likes": likes_count,
                    "comments": comments_count,
                    "video_links": [video_url] if video_url else [],
                    "image_links": [display_url] if display_url else [],
                    "thumbnail": display_url,
                    "caption": str(post.get("caption") or "").strip(),
                    "isVideo": bool(post.get("is_video")),
                    "media_type": "video" if post.get("is_video") else "image",
                }
            )

    return normalized


def extract_post_id(post: Dict[str, Any]) -> str:
    post_id = post.get("id")
    if post_id:
        return str(post_id)

    shortcode = post.get("shortcode")
    if shortcode:
        return str(shortcode)

    url = str(post.get("post_url") or post.get("url") or "")
    match = re.search(r"instagram\.com/p/([^/?#]+)/?", url, flags=re.IGNORECASE)
    if match:
        return match.group(1)

    return ""


def extract_post_shortcode(post: Dict[str, Any]) -> str:
    shortcode = post.get("shortcode")
    if shortcode:
        return str(shortcode)

    url = str(post.get("post_url") or post.get("url") or "")
    match = re.search(r"instagram\.com/p/([^/?#]+)/?", url, flags=re.IGNORECASE)
    if match:
        return match.group(1)

    return ""


def build_post_url(post: Dict[str, Any]) -> str:
    direct = str(post.get("post_url") or post.get("url") or "").strip()
    if direct:
        return direct

    shortcode = extract_post_shortcode(post)
    if shortcode:
        return f"https://www.instagram.com/p/{shortcode}/"

    raise PipelineError("No se pudo construir la URL del post de Instagram.")


def infer_post_type(post: Dict[str, Any]) -> str:
    videos = safe_list(post.get("video_links"))
    images = safe_list(post.get("image_links"))
    if videos and images:
        return "mixed"
    if videos:
        return "video"
    if images:
        return "image"
    return "unknown"


def media_urls(post: Dict[str, Any]) -> List[str]:
    urls: List[str] = []
    for key in ("video_links", "image_links"):
        value = post.get(key)
        if isinstance(value, list):
            for item in value:
                if isinstance(item, str) and item.strip():
                    urls.append(item.strip())
    return urls


def build_post_context(
    post: Dict[str, Any],
    post_index: int,
    post_url: str,
    source_profile_input: str,
    source_profile_username: str,
    run_timestamp: str,
    row_status: str,
) -> Dict[str, Any]:
    post_id = extract_post_id(post)
    shortcode = extract_post_shortcode(post)
    username = str(post.get("account_username") or source_profile_username)
    likes = post.get("likes", "")
    comments = post.get("comments", "")
    posted_at = str(post.get("posted") or "")
    media = media_urls(post)
    author_profile_url = f"https://www.instagram.com/{username}/" if username else ""

    return {
        "run_timestamp_utc": run_timestamp,
        "row_status": row_status,
        "source_profile_input": source_profile_input,
        "source_profile_username": source_profile_username,
        "post_sequence": post_index,
        "post_id": post_id,
        "post_shortcode": shortcode,
        "post_url": post_url,
        "post_target_url": post_url,
        "post_type": infer_post_type(post),
        "post_published_at": posted_at,
        "post_published_timestamp": parse_human_datetime_to_timestamp(posted_at),
        "post_author_username": username,
        "post_author_profile_url": author_profile_url,
        "post_author_verified": post.get("account_verified", ""),
        "post_likes": likes,
        "post_comments_count_api1": comments,
        "post_video_count": len(safe_list(post.get("video_links"))),
        "post_image_count": len(safe_list(post.get("image_links"))),
        "post_thumbnail_url": str(post.get("thumbnail") or ""),
        "post_media_urls_json": to_json(media),
        "post_scraper_id": str(post.get("id") or ""),
        "post_caption": str(post.get("caption") or "").strip(),
    }


def build_post_summary_row(post_context: Dict[str, Any], comments_scraped: int) -> Dict[str, Any]:
    return {
        "run_timestamp_utc": post_context.get("run_timestamp_utc", ""),
        "row_status": post_context.get("row_status", "OK"),
        "source_profile_input": post_context.get("source_profile_input", ""),
        "source_profile_username": post_context.get("source_profile_username", ""),
        "post_sequence": post_context.get("post_sequence", ""),
        "publication_id": post_context.get("post_id", ""),
        "post_shortcode": post_context.get("post_shortcode", ""),
        "post_url": post_context.get("post_url", ""),
        "post_target_url": post_context.get("post_target_url", ""),
        "post_type": post_context.get("post_type", ""),
        "post_published_at": post_context.get("post_published_at", ""),
        "post_published_timestamp": post_context.get("post_published_timestamp", ""),
        "post_author_username": post_context.get("post_author_username", ""),
        "post_author_profile_url": post_context.get("post_author_profile_url", ""),
        "post_author_verified": post_context.get("post_author_verified", ""),
        "post_likes": post_context.get("post_likes", ""),
        "post_comments_count_api1": post_context.get("post_comments_count_api1", ""),
        "post_video_count": post_context.get("post_video_count", ""),
        "post_image_count": post_context.get("post_image_count", ""),
        "post_thumbnail_url": post_context.get("post_thumbnail_url", ""),
        "post_media_urls_json": post_context.get("post_media_urls_json", "[]"),
        "post_scraper_id": post_context.get("post_scraper_id", ""),
        "comments_scraped": comments_scraped,
        "content": post_context.get("post_caption", ""),
    }


def score_row(row: Dict[str, Any]) -> int:
    return sum(1 for value in row.values() if value not in ("", None, [], {}))


def merge_richer(existing: Dict[str, Any], incoming: Dict[str, Any]) -> Dict[str, Any]:
    if score_row(incoming) > score_row(existing):
        return incoming
    return existing


def extract_comment_text(comment: Dict[str, Any]) -> str:
    for key in ("text", "comment", "commentText", "message", "body"):
        value = comment.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()
    return ""


def comment_key(comment: Dict[str, Any]) -> str:
    cid = comment.get("id")
    if cid:
        return f"id::{cid}"

    owner = str(comment.get("ownerId") or "")
    created = str(comment.get("timestamp") or comment.get("createdAt") or "")
    text = extract_comment_text(comment)
    return f"fallback::{owner}|{created}|{text[:80]}"


def normalize_comment(comment: Dict[str, Any], source: str, post_url: str) -> Dict[str, Any]:
    owner = safe_dict(comment.get("owner"))
    owner_username = str(comment.get("ownerUsername") or owner.get("username") or "").strip()
    owner_id = str(comment.get("ownerId") or owner.get("id") or "").strip()
    comment_id = str(comment.get("id") or "").strip()
    created_at = str(comment.get("timestamp") or comment.get("createdAt") or "").strip()
    created_ts = parse_comment_timestamp(comment.get("timestamp") or comment.get("createdAt"))

    likes = comment.get("likesCount")
    if likes in (None, ""):
        likes = comment.get("likes", "")
    replies = comment.get("repliesCount")
    if replies in (None, ""):
        replies = comment.get("replies", "")

    try:
        likes_int = int(likes) if likes not in ("", None) else 0
    except (TypeError, ValueError):
        likes_int = 0

    comment_url = str(comment.get("url") or comment.get("commentUrl") or "").strip()
    if not comment_url and post_url and comment_id:
        comment_url = f"{post_url}?comment_id={comment_id}"

    actor_profile_url = str(comment.get("ownerProfileUrl") or "").strip()
    if not actor_profile_url and owner_username:
        actor_profile_url = f"https://www.instagram.com/{owner_username}/"

    return {
        "comment_source": source,
        "comment_id": comment_id,
        "comment_post_id": str(comment.get("postId") or "").strip(),
        "comment_url": comment_url,
        "comment_created_at": created_at,
        "comment_created_timestamp": created_ts,
        "comment_text": extract_comment_text(comment),
        "comment_likes": likes,
        "comment_replies": replies,
        "comment_reactions_total": likes_int,
        "comment_reactions_json": to_json([{"type": "LIKE", "count": likes_int}] if likes_int else []),
        "comment_actor_id": owner_id,
        "comment_actor_username": owner_username,
        "comment_actor_profile_url": actor_profile_url,
        "comment_actor_verified": comment.get("ownerIsVerified", owner.get("isVerified", "")),
        "comment_actor_picture_url": str(
            comment.get("ownerProfilePicUrl") or owner.get("profilePicUrl") or owner.get("profilePic", "")
        ).strip(),
    }


def parse_api2_items(items: List[Dict[str, Any]], post_url: str) -> List[Dict[str, Any]]:
    comments: Dict[str, Dict[str, Any]] = {}

    for item in items:
        looks_like_comment = bool(
            item.get("id")
            and (
                item.get("text")
                or item.get("comment")
                or item.get("commentText")
                or item.get("message")
                or item.get("ownerUsername")
            )
        )
        if looks_like_comment:
            key = comment_key(item)
            normalized = normalize_comment(item, "flat_item", post_url)
            if key in comments:
                comments[key] = merge_richer(comments[key], normalized)
            else:
                comments[key] = normalized

        nested_comments = item.get("comments")
        if isinstance(nested_comments, list):
            for nested in nested_comments:
                if not isinstance(nested, dict):
                    continue
                key = comment_key(nested)
                normalized = normalize_comment(nested, "nested_comments", post_url)
                if key in comments:
                    comments[key] = merge_richer(comments[key], normalized)
                else:
                    comments[key] = normalized

    return list(comments.values())


def build_comment_output_row(post_context: Dict[str, Any], comment: Dict[str, Any]) -> Dict[str, Any]:
    publication_id = str(post_context.get("post_id") or comment.get("comment_post_id") or "")
    return {
        "run_timestamp_utc": post_context.get("run_timestamp_utc", ""),
        "row_status": post_context.get("row_status", "OK"),
        "source_profile_input": post_context.get("source_profile_input", ""),
        "source_profile_username": post_context.get("source_profile_username", ""),
        "post_sequence": post_context.get("post_sequence", ""),
        "publication_id": publication_id,
        "post_url": post_context.get("post_url", ""),
        "comment_id": comment.get("comment_id", ""),
        "comment_created_at": comment.get("comment_created_at", ""),
        "comment_created_timestamp": comment.get("comment_created_timestamp", ""),
        "comment_text": comment.get("comment_text", ""),
        "comment_url": comment.get("comment_url", ""),
        "comment_likes": comment.get("comment_likes", ""),
        "comment_replies": comment.get("comment_replies", ""),
        "comment_reactions_total": comment.get("comment_reactions_total", ""),
        "comment_reactions_json": comment.get("comment_reactions_json", "[]"),
        "comment_actor_id": comment.get("comment_actor_id", ""),
        "comment_actor_username": comment.get("comment_actor_username", ""),
        "comment_actor_profile_url": comment.get("comment_actor_profile_url", ""),
        "comment_actor_verified": comment.get("comment_actor_verified", ""),
        "comment_actor_picture_url": comment.get("comment_actor_picture_url", ""),
        "comment_source": comment.get("comment_source", ""),
    }


def sanitize_excel_value(column: str, value: Any) -> str:
    if value is None:
        text = ""
    elif isinstance(value, bool):
        text = "TRUE" if value else "FALSE"
    else:
        text = str(value)

    text = text.replace("\r\n", " ").replace("\n", " ").replace("\r", " ").strip()
    text = re.sub(r"\s+", " ", text)

    if text.startswith(("=", "+", "-", "@")):
        text = "'" + text

    if column in EXCEL_TEXT_COLUMNS and text and not text.startswith("'"):
        text = "'" + text

    return text


def ordered_post_rows(rows: Iterable[Dict[str, Any]]) -> List[Dict[str, Any]]:
    data = list(rows)

    def as_int(value: Any, default: int) -> int:
        try:
            if value in ("", None):
                return default
            return int(value)
        except (TypeError, ValueError):
            return default

    data.sort(
        key=lambda row: (
            as_int(row.get("post_sequence"), 10**9),
            str(row.get("publication_id") or ""),
        )
    )
    return data


def ordered_comment_rows(rows: Iterable[Dict[str, Any]]) -> List[Dict[str, Any]]:
    data = list(rows)

    def as_int(value: Any, default: int) -> int:
        try:
            if value in ("", None):
                return default
            return int(value)
        except (TypeError, ValueError):
            return default

    data.sort(
        key=lambda row: (
            as_int(row.get("post_sequence"), 10**9),
            as_int(row.get("comment_created_timestamp"), 10**18),
            str(row.get("comment_id") or ""),
        )
    )
    return data


def write_posts_csv(path: Path, rows: Iterable[Dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    sorted_rows = ordered_post_rows(rows)
    with path.open("w", newline="", encoding="utf-8-sig") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=POSTS_COLUMNS,
            delimiter=";",
            quoting=csv.QUOTE_ALL,
            lineterminator="\n",
        )
        writer.writeheader()
        for row in sorted_rows:
            clean_row = {col: sanitize_excel_value(col, row.get(col, "")) for col in POSTS_COLUMNS}
            writer.writerow(clean_row)


def write_comments_csv(path: Path, rows: Iterable[Dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    sorted_rows = ordered_comment_rows(rows)
    with path.open("w", newline="", encoding="utf-8-sig") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=COMMENTS_COLUMNS,
            delimiter=";",
            quoting=csv.QUOTE_ALL,
            lineterminator="\n",
        )
        writer.writeheader()
        for row in sorted_rows:
            if not str(row.get("comment_id") or "").strip() and not str(row.get("comment_text") or "").strip():
                continue
            clean_row = {col: sanitize_excel_value(col, row.get(col, "")) for col in COMMENTS_COLUMNS}
            writer.writerow(clean_row)


def pipeline() -> int:
    cfg = load_config()
    run_timestamp = now_utc_iso()
    post_rows: List[Dict[str, Any]] = []
    comment_rows: List[Dict[str, Any]] = []

    source_profile_username = extract_profile_username(cfg.profile_input)
    session = requests.Session()
    session.headers.update({"Content-Type": "application/json"})
    ig_comments_auth_client = build_instaloader_auth_client()
    instaloader_retry_attempts = max(parse_int("INSTALOADER_COMMENT_RETRY_ATTEMPTS", 3), 1)
    instaloader_retry_sleep_seconds = max(parse_float("INSTALOADER_COMMENT_RETRY_SLEEP_SECONDS", 180.0), 0.0)

    candidate_posts_limit = max(cfg.posts_limit, MIN_POSTS_SCAN_LIMIT, TARGET_VIDEO_POSTS)
    print(
        f"[INFO] Obteniendo hasta {candidate_posts_limit} posts recientes de {cfg.profile_input} "
        f"para seleccionar {TARGET_VIDEO_POSTS} videos con >{MIN_VIDEO_COMMENTS} comentarios"
    )
    api1_payload = {
        "maxResults": candidate_posts_limit,
        "usernames": [cfg.profile_input],
    }

    cfg.raw_output_dir.mkdir(parents=True, exist_ok=True)
    base_row_status = "OK"
    try:
        posts = run_actor_sync_get_dataset_items(session, cfg, cfg.actor_posts, api1_payload)
        save_json(cfg.raw_output_dir / "posts_api1.json", posts)
        posts = posts[:candidate_posts_limit]
    except Exception as exc:
        fallback_exc: Optional[Exception] = None
        try:
            print(
                f"[WARN] API 1 principal no disponible ({exc}). Probando actor fallback de perfil (sin alquiler)."
            )
            fallback_payload = {
                "instagramUsernames": [cfg.profile_input],
                "retries": max(cfg.retry_attempts, 1),
            }
            fallback_items = run_actor_sync_get_dataset_items(
                session,
                cfg,
                FALLBACK_ACTOR_POSTS_PROFILE,
                fallback_payload,
            )
            save_json(cfg.raw_output_dir / "posts_api1_fallback_profile.json", fallback_items)
            posts = normalize_fallback_profile_scraper_posts(fallback_items, source_profile_username)
            save_json(cfg.raw_output_dir / "posts_api1.json", posts)
            posts = posts[:candidate_posts_limit]
            base_row_status = "FALLBACK_API1"
            print(
                f"[INFO] Fallback API 1 OK ({FALLBACK_ACTOR_POSTS_PROFILE}). Posts normalizados: {len(posts)}"
            )
        except Exception as fallback_run_exc:
            fallback_exc = fallback_run_exc
            posts = []

        if posts:
            pass
        else:
            cached_posts = load_json_list(cfg.raw_output_dir / "posts_api1.json")
            if not cached_posts:
                extra = f" | Error fallback: {fallback_exc}" if fallback_exc else ""
                raise PipelineError(
                    f"No se pudo leer posts de API 1, ni fallback, ni cache local. "
                    f"Error principal: {exc}{extra}"
                ) from exc
            print(
                f"[WARN] API 1 no disponible ({exc}). "
                f"{'Fallback falló; ' if fallback_exc else ''}Usando cache local en {cfg.raw_output_dir / 'posts_api1.json'}"
            )
            posts = cached_posts[:candidate_posts_limit]
            base_row_status = "CACHED_API1"

    if not posts:
        print("[WARN] API 1 no devolvió posts.")
        write_posts_csv(cfg.output_posts_csv, post_rows)
        write_comments_csv(cfg.output_comments_csv, comment_rows)
        print(f"[OK] CSV publicaciones vacío en {cfg.output_posts_csv}")
        return 0

    selected_posts = select_target_video_posts(posts)
    print(
        f"[INFO] Posts candidatos recibidos: {len(posts)} | "
        f"videos seleccionados con >{MIN_VIDEO_COMMENTS} comentarios: {len(selected_posts)} (máx {TARGET_VIDEO_POSTS})"
    )

    if not selected_posts:
        print(
            f"[WARN] No se encontraron videos con más de {MIN_VIDEO_COMMENTS} comentarios en los posts analizados."
        )
        write_posts_csv(cfg.output_posts_csv, post_rows)
        write_comments_csv(cfg.output_comments_csv, comment_rows)
        print(f"[OK] CSV publicaciones vacío en {cfg.output_posts_csv}")
        print(f"[OK] CSV comentarios vacío en {cfg.output_comments_csv}")
        return 0

    if len(selected_posts) < TARGET_VIDEO_POSTS:
        print(
            f"[WARN] Solo se encontraron {len(selected_posts)} videos que cumplen el criterio "
            f"(objetivo: {TARGET_VIDEO_POSTS})."
        )

    posts = selected_posts

    total_comments = 0

    for index, post in enumerate(posts, start=1):
        post_id = extract_post_id(post) or f"post_{index}"

        try:
            post_url = build_post_url(post)
        except PipelineError as exc:
            print(f"[ERROR] Post {post_id} sin URL válida: {exc}", file=sys.stderr)
            post_context = build_post_context(
                post=post,
                post_index=index,
                post_url="",
                source_profile_input=cfg.profile_input,
                source_profile_username=source_profile_username,
                run_timestamp=run_timestamp,
                row_status="ERROR_POST_URL",
            )
            post_rows.append(build_post_summary_row(post_context, 0))
            continue

        post_context = build_post_context(
            post=post,
            post_index=index,
            post_url=post_url,
            source_profile_input=cfg.profile_input,
            source_profile_username=source_profile_username,
            run_timestamp=run_timestamp,
            row_status=base_row_status,
        )

        print(f"[INFO] ({index}/{len(posts)}) Scrapeando todos los comentarios de post {post_id}")
        api2_payload = {
            "directUrls": [post_url],
        }

        comments: List[Dict[str, Any]] = []
        instaloader_expected_total: Optional[int] = None

        if ig_comments_auth_client is not None:
            merged_instaloader_comments: Dict[str, Dict[str, Any]] = {}

            def merge_instaloader_batch(batch: List[Dict[str, Any]]) -> None:
                for row in batch:
                    cid = str(row.get("comment_id") or "").strip()
                    key = (
                        f"id::{cid}"
                        if cid
                        else f"norm::{row.get('comment_actor_id','')}|{row.get('comment_created_timestamp','')}|"
                        f"{str(row.get('comment_text',''))[:80]}"
                    )
                    if key in merged_instaloader_comments:
                        merged_instaloader_comments[key] = merge_richer(merged_instaloader_comments[key], row)
                    else:
                        merged_instaloader_comments[key] = row

            instaloader_last_exc: Optional[Exception] = None
            for attempt in range(1, instaloader_retry_attempts + 1):
                try:
                    batch_comments, instaloader_expected_total = scrape_all_comments_with_instaloader(
                        ig_comments_auth_client,
                        post_context,
                    )
                    merge_instaloader_batch(batch_comments)
                    comments = list(merged_instaloader_comments.values())
                    instaloader_last_exc = None
                    break
                except InstaloaderPartialCommentsError as exc:
                    instaloader_last_exc = exc
                    if exc.expected_total is not None:
                        instaloader_expected_total = exc.expected_total
                    merge_instaloader_batch(exc.partial_comments)
                    comments = list(merged_instaloader_comments.values())
                    print(
                        f"[WARN] Instaloader interrumpido en post {post_id} "
                        f"(intento {attempt}/{instaloader_retry_attempts}) con {len(comments)} comentarios: "
                        f"{exc.original_exc}",
                        file=sys.stderr,
                    )
                    if attempt < instaloader_retry_attempts and is_instaloader_transient_error(exc.original_exc):
                        if instaloader_retry_sleep_seconds > 0:
                            print(
                                f"[WARN] Esperando {instaloader_retry_sleep_seconds:.0f}s para reintentar Instaloader "
                                f"en post {post_id}..."
                            )
                            time.sleep(instaloader_retry_sleep_seconds)
                        continue
                    break
                except Exception as exc:
                    instaloader_last_exc = exc
                    print(
                        f"[WARN] Instaloader falló para post {post_id} "
                        f"(intento {attempt}/{instaloader_retry_attempts}): {exc}",
                        file=sys.stderr,
                    )
                    if attempt < instaloader_retry_attempts and is_instaloader_transient_error(exc):
                        if instaloader_retry_sleep_seconds > 0:
                            print(
                                f"[WARN] Esperando {instaloader_retry_sleep_seconds:.0f}s para reintentar Instaloader "
                                f"en post {post_id}..."
                            )
                            time.sleep(instaloader_retry_sleep_seconds)
                        continue
                    break

            if comments:
                post_context["row_status"] = (
                    f"{post_context['row_status']}+IG_AUTH" if post_context.get("row_status") else "IG_AUTH"
                )
                if instaloader_expected_total is not None:
                    print(
                        f"[INFO] Post {post_id}: Instaloader acumuló {len(comments)} comentarios "
                        f"(conteo IG: {instaloader_expected_total})"
                    )
                    if len(comments) + 2 < instaloader_expected_total:
                        print(
                            f"[WARN] Extracción todavía incompleta en Instaloader para post {post_id}: "
                            f"{len(comments)} vs {instaloader_expected_total} reportados por Instagram",
                            file=sys.stderr,
                        )
                else:
                    print(f"[INFO] Post {post_id}: Instaloader acumuló {len(comments)} comentarios")
            elif instaloader_last_exc is not None:
                print(
                    f"[WARN] Sin resultados útiles de Instaloader para post {post_id}; intentando fallback con Apify.",
                    file=sys.stderr,
                )

        if not comments:
            try:
                api2_items = run_actor_sync_get_dataset_items(session, cfg, cfg.actor_comments, api2_payload)
                save_json(
                    cfg.raw_output_dir / f"post_{index}_{safe_file_token(post_id)}_api2.json",
                    api2_items,
                )
                comments = parse_api2_items(api2_items, post_url)
            except Exception as exc:
                cached_items = load_cached_api2_items(cfg.raw_output_dir, index, post_id)
                if cached_items:
                    print(
                        f"[WARN] API 2 no disponible para post {post_id} ({exc}). Usando cache local.",
                        file=sys.stderr,
                    )
                    comments = parse_api2_items(cached_items, post_url)
                    post_context["row_status"] = (
                        "CACHED_API1_API2" if post_context["row_status"] == "CACHED_API1" else "CACHED_API2"
                    )
                else:
                    print(f"[ERROR] Falló API 2 para post {post_id}: {exc}", file=sys.stderr)
                    post_context["row_status"] = "ERROR_API2"

        post_rows.append(build_post_summary_row(post_context, len(comments)))

        if not comments:
            print(f"[INFO] Post {post_id} sin comentarios en el resultado.")
        else:
            total_comments += len(comments)
            for comment in comments:
                comment_rows.append(build_comment_output_row(post_context, comment))
            print(f"[INFO] Post {post_id}: {len(comments)} comentarios únicos")

        if index < len(posts):
            time.sleep(cfg.delay_between_posts_seconds)

    write_posts_csv(cfg.output_posts_csv, post_rows)
    write_comments_csv(cfg.output_comments_csv, comment_rows)

    print("[OK] Pipeline finalizado")
    print(f"[OK] Publicaciones procesadas: {len(posts)}")
    print(f"[OK] Comentarios guardados: {total_comments}")
    print(f"[OK] CSV publicaciones: {cfg.output_posts_csv}")
    print(f"[OK] CSV comentarios: {cfg.output_comments_csv}")
    print(f"[OK] JSON crudo: {cfg.raw_output_dir}")
    return 0


def main() -> None:
    try:
        sys.exit(pipeline())
    except PipelineError as exc:
        print(f"[ERROR] {exc}", file=sys.stderr)
        sys.exit(1)
    except KeyboardInterrupt:
        print("\n[ERROR] Ejecución interrumpida por el usuario.", file=sys.stderr)
        sys.exit(130)


if __name__ == "__main__":
    main()
