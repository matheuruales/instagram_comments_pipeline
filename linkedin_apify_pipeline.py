#!/usr/bin/env python3
"""LinkedIn leads/comments pipeline using two Apify actors.

Flow:
1) Fetch latest posts from apimaestro/linkedin-profile-posts.
2) For each post (sequentially), scrape comments from harvestapi/linkedin-profile-posts.
3) Flatten and deduplicate comments.
4) Save a structured CSV.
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


TRUE_VALUES = {"1", "true", "yes", "y", "on"}

EXCEL_TEXT_COLUMNS = {
    "publication_id",
    "post_id",
    "post_activity_urn",
    "post_share_urn",
    "post_ugc_post_urn",
    "post_published_timestamp",
    "post_api2_id",
    "comment_id",
    "comment_post_id",
    "comment_created_timestamp",
}

POSTS_COLUMNS = [
    "run_timestamp_utc",
    "row_status",
    "source_profile_url",
    "source_profile_username",
    "post_sequence",
    "publication_id",
    "post_activity_urn",
    "post_share_urn",
    "post_ugc_post_urn",
    "post_url",
    "post_target_url",
    "post_type",
    "post_published_at",
    "post_published_relative",
    "post_published_timestamp",
    "post_author_name",
    "post_author_username",
    "post_author_profile_url",
    "post_total_reactions",
    "post_like",
    "post_support",
    "post_love",
    "post_insight",
    "post_celebrate",
    "post_funny",
    "post_comments_count_api1",
    "post_reposts",
    "post_api2_id",
    "post_api2_likes",
    "post_api2_comments",
    "post_api2_shares",
    "post_api2_reactions_json",
    "comments_scraped",
    "conten",
]

COMMENTS_COLUMNS = [
    "run_timestamp_utc",
    "row_status",
    "source_profile_url",
    "post_sequence",
    "publication_id",
    "post_url",
    "comment_id",
    "comment_created_at",
    "comment_created_timestamp",
    "comment_text",
    "comment_url",
    "comment_likes",
    "comment_comments",
    "comment_shares",
    "comment_reactions_total",
    "comment_reactions_json",
    "comment_actor_id",
    "comment_actor_name",
    "comment_actor_linkedin_url",
    "comment_actor_position",
    "comment_source",
]


class PipelineError(Exception):
    """Raised for non-recoverable pipeline configuration and data errors."""


class RetryableApiError(Exception):
    """Raised when HTTP call should be retried."""


@dataclass
class Config:
    apify_token: str
    profile_url: str
    posts_limit: int
    max_comments: int
    max_reactions: int
    include_quote_posts: bool
    include_reposts: bool
    scrape_reactions: bool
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
    profile_url = os.getenv("LINKEDIN_PROFILE_URL", "").strip()

    if not apify_token:
        raise PipelineError("Falta APIFY_TOKEN en el .env")
    if not profile_url:
        raise PipelineError("Falta LINKEDIN_PROFILE_URL en el .env")

    output_posts_csv = Path(
        os.getenv("OUTPUT_POSTS_CSV", os.getenv("OUTPUT_CSV", "output/linkedin_posts_summary.csv"))
    ).expanduser()
    raw_output_dir = Path(os.getenv("RAW_OUTPUT_DIR", "output/raw")).expanduser()
    output_comments_csv = Path(
        os.getenv("OUTPUT_COMMENTS_CSV", "output/linkedin_comments.csv")
    ).expanduser()

    return Config(
        apify_token=apify_token,
        profile_url=profile_url,
        posts_limit=parse_int("POSTS_LIMIT", 5),
        max_comments=parse_int("MAX_COMMENTS", 200),
        max_reactions=parse_int("MAX_REACTIONS", 20),
        include_quote_posts=parse_bool(os.getenv("INCLUDE_QUOTE_POSTS"), True),
        include_reposts=parse_bool(os.getenv("INCLUDE_REPOSTS"), True),
        scrape_reactions=parse_bool(os.getenv("SCRAPE_REACTIONS"), False),
        include_empty_post_rows=parse_bool(os.getenv("INCLUDE_EMPTY_POST_ROWS"), False),
        delay_between_posts_seconds=parse_float("DELAY_BETWEEN_POSTS_SECONDS", 2.0),
        timeout_seconds=parse_int("APIFY_TIMEOUT_SECONDS", 600),
        retry_attempts=parse_int("RETRY_ATTEMPTS", 3),
        retry_backoff_seconds=parse_float("RETRY_BACKOFF_SECONDS", 2.0),
        output_posts_csv=output_posts_csv,
        output_comments_csv=output_comments_csv,
        raw_output_dir=raw_output_dir,
        actor_posts=os.getenv("APIFY_ACTOR_POSTS", "apimaestro/linkedin-profile-posts").strip(),
        actor_comments=os.getenv("APIFY_ACTOR_COMMENTS", "harvestapi/linkedin-profile-posts").strip(),
    )


def actor_to_path(actor_id: str) -> str:
    return actor_id.replace("/", "~")


def now_utc_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def to_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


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


def load_cached_api2_items(raw_dir: Path, index: int, post_id: str) -> List[Dict[str, Any]]:
    direct = raw_dir / f"post_{index}_{post_id}_api2.json"
    items = load_json_list(direct)
    if items:
        return items

    candidates = sorted(raw_dir.glob(f"post_{index}_*_api2.json"))
    for candidate in candidates:
        items = load_json_list(candidate)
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


def extract_post_id(post: Dict[str, Any]) -> str:
    urn = post.get("urn") if isinstance(post.get("urn"), dict) else {}
    activity = urn.get("activity_urn")
    if activity:
        return str(activity)

    full_urn = str(post.get("full_urn") or "")
    match = re.search(r":(\d+)$", full_urn)
    if match:
        return match.group(1)

    url = str(post.get("url") or "")
    match = re.search(r"activity-(\d+)", url)
    if match:
        return match.group(1)

    return ""


def build_target_url(post: Dict[str, Any]) -> str:
    urn = post.get("urn") if isinstance(post.get("urn"), dict) else {}
    activity = urn.get("activity_urn")
    if activity:
        return f"https://www.linkedin.com/feed/update/urn:li:activity:{activity}/"

    full_urn = str(post.get("full_urn") or "")
    if full_urn.startswith("urn:li:ugcPost:"):
        return f"https://www.linkedin.com/feed/update/{full_urn}/"

    url = str(post.get("url") or "").strip()
    if url:
        return url

    post_id = extract_post_id(post)
    if post_id:
        return f"https://www.linkedin.com/feed/update/urn:li:activity:{post_id}/"

    raise PipelineError("No se pudo construir targetUrl para un post.")


def safe_dict(data: Any) -> Dict[str, Any]:
    return data if isinstance(data, dict) else {}


def score_row(row: Dict[str, Any]) -> int:
    return sum(1 for value in row.values() if value not in ("", None, [], {}))


def merge_richer(existing: Dict[str, Any], incoming: Dict[str, Any]) -> Dict[str, Any]:
    if score_row(incoming) > score_row(existing):
        return incoming
    return existing


def comment_key(comment: Dict[str, Any]) -> str:
    cid = comment.get("id")
    if cid:
        return f"id::{cid}"

    url = str(comment.get("linkedinUrl") or "")
    actor = safe_dict(comment.get("actor")).get("id") or ""
    created = comment.get("createdAtTimestamp") or comment.get("createdAt") or ""
    text = extract_comment_text(comment)
    return f"fallback::{url}|{actor}|{created}|{text[:80]}"


def extract_comment_text(comment: Dict[str, Any]) -> str:
    for key in ("commentary", "text", "commentText", "message"):
        value = comment.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()
    return ""


def normalize_comment(comment: Dict[str, Any], source: str) -> Dict[str, Any]:
    engagement = safe_dict(comment.get("engagement"))
    actor = safe_dict(comment.get("actor"))
    picture = safe_dict(actor.get("picture"))
    query = safe_dict(comment.get("query"))

    reactions = engagement.get("reactions")
    if not isinstance(reactions, list):
        reactions = []

    reactions_total = 0
    for item in reactions:
        if isinstance(item, dict):
            count = item.get("count")
            if isinstance(count, (int, float)):
                reactions_total += int(count)
            elif count is None:
                reactions_total += 1

    return {
        "comment_source": source,
        "comment_id": str(comment.get("id") or ""),
        "comment_post_id": str(comment.get("postId") or ""),
        "comment_url": str(comment.get("linkedinUrl") or ""),
        "comment_created_at": str(comment.get("createdAt") or ""),
        "comment_created_timestamp": comment.get("createdAtTimestamp") or "",
        "comment_text": extract_comment_text(comment),
        "comment_attributes_json": to_json(comment.get("commentaryAttributes") or []),
        "comment_query_post_url": str(query.get("post") or ""),
        "comment_likes": engagement.get("likes", ""),
        "comment_comments": engagement.get("comments", ""),
        "comment_shares": engagement.get("shares", ""),
        "comment_reactions_total": reactions_total,
        "comment_reactions_json": to_json(reactions),
        "comment_pinned": comment.get("pinned", ""),
        "comment_contributed": comment.get("contributed", ""),
        "comment_edited": comment.get("edited", ""),
        "comment_actor_id": str(actor.get("id") or ""),
        "comment_actor_name": str(actor.get("name") or ""),
        "comment_actor_type": str(actor.get("type") or ""),
        "comment_actor_linkedin_url": str(actor.get("linkedinUrl") or ""),
        "comment_actor_position": str(actor.get("position") or ""),
        "comment_actor_author": actor.get("author", ""),
        "comment_actor_picture_url": str(actor.get("pictureUrl") or picture.get("url") or ""),
    }


def parse_api2_items(items: List[Dict[str, Any]]) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    comments: Dict[str, Dict[str, Any]] = {}
    post_item: Dict[str, Any] = {}

    for item in items:
        item_type = item.get("type")
        looks_like_comment = item_type == "comment" or (
            item_type in (None, "")
            and bool(item.get("id"))
            and any(k in item for k in ("commentary", "text", "commentText", "message"))
        )

        if looks_like_comment:
            key = comment_key(item)
            normalized = normalize_comment(item, "flat_item")
            if key in comments:
                comments[key] = merge_richer(comments[key], normalized)
            else:
                comments[key] = normalized

        if item_type == "post":
            post_item = item

        nested_comments = item.get("comments")
        if isinstance(nested_comments, list):
            for nested in nested_comments:
                if not isinstance(nested, dict):
                    continue
                key = comment_key(nested)
                normalized = normalize_comment(nested, "nested_post_comments")
                if key in comments:
                    comments[key] = merge_richer(comments[key], normalized)
                else:
                    comments[key] = normalized

    return list(comments.values()), post_item


def build_post_context(
    post: Dict[str, Any],
    post_index: int,
    target_url: str,
    source_profile_url: str,
    run_timestamp: str,
    row_status: str = "OK",
) -> Dict[str, Any]:
    urn = safe_dict(post.get("urn"))
    posted_at = safe_dict(post.get("posted_at"))
    author = safe_dict(post.get("author"))
    stats = safe_dict(post.get("stats"))
    media = safe_dict(post.get("media"))

    return {
        "run_timestamp_utc": run_timestamp,
        "row_status": row_status,
        "source_profile_url": source_profile_url,
        "source_profile_username": str(author.get("username") or ""),
        "post_sequence": post_index,
        "post_id": extract_post_id(post),
        "post_activity_urn": str(urn.get("activity_urn") or ""),
        "post_share_urn": str(urn.get("share_urn") or ""),
        "post_ugc_post_urn": str(urn.get("ugcPost_urn") or ""),
        "post_full_urn": str(post.get("full_urn") or ""),
        "post_url": str(post.get("url") or ""),
        "post_target_url": target_url,
        "post_type": str(post.get("post_type") or ""),
        "post_published_at": str(posted_at.get("date") or ""),
        "post_published_relative": str(posted_at.get("relative") or ""),
        "post_published_timestamp": posted_at.get("timestamp") or "",
        "post_text": str(post.get("text") or "").strip(),
        "post_author_first_name": str(author.get("first_name") or ""),
        "post_author_last_name": str(author.get("last_name") or ""),
        "post_author_headline": str(author.get("headline") or ""),
        "post_author_username": str(author.get("username") or ""),
        "post_author_profile_url": str(author.get("profile_url") or ""),
        "post_author_picture": str(author.get("profile_picture") or ""),
        "post_total_reactions": stats.get("total_reactions", ""),
        "post_like": stats.get("like", ""),
        "post_support": stats.get("support", ""),
        "post_love": stats.get("love", ""),
        "post_insight": stats.get("insight", ""),
        "post_celebrate": stats.get("celebrate", ""),
        "post_funny": stats.get("funny", ""),
        "post_comments": stats.get("comments", ""),
        "post_reposts": stats.get("reposts", ""),
        "post_media_type": str(media.get("type") or ""),
        "post_media_url": str(media.get("url") or ""),
        "post_api2_id": "",
        "post_api2_linkedin_url": "",
        "post_api2_posted_at": "",
        "post_api2_likes": "",
        "post_api2_comments": "",
        "post_api2_shares": "",
        "post_api2_reactions_json": "[]",
    }


def enrich_post_context_with_api2(post_context: Dict[str, Any], post_item: Dict[str, Any]) -> Dict[str, Any]:
    if not post_item:
        return post_context

    result = dict(post_context)
    engagement = safe_dict(post_item.get("engagement"))
    posted_at = safe_dict(post_item.get("postedAt"))
    reactions = engagement.get("reactions")
    if not isinstance(reactions, list):
        reactions = []

    result["post_api2_id"] = str(post_item.get("id") or "")
    result["post_api2_linkedin_url"] = str(post_item.get("linkedinUrl") or "")
    result["post_api2_posted_at"] = str(posted_at.get("date") or "")
    result["post_api2_likes"] = engagement.get("likes", "")
    result["post_api2_comments"] = engagement.get("comments", "")
    result["post_api2_shares"] = engagement.get("shares", "")
    result["post_api2_reactions_json"] = to_json(reactions)
    return result


def build_post_summary_row(post_context: Dict[str, Any], comments_scraped: int) -> Dict[str, Any]:
    author_name = " ".join(
        [
            str(post_context.get("post_author_first_name") or "").strip(),
            str(post_context.get("post_author_last_name") or "").strip(),
        ]
    ).strip()
    if not author_name:
        author_name = str(post_context.get("source_profile_username") or "")

    return {
        "run_timestamp_utc": post_context.get("run_timestamp_utc", ""),
        "row_status": post_context.get("row_status", "OK"),
        "source_profile_url": post_context.get("source_profile_url", ""),
        "source_profile_username": post_context.get("source_profile_username", ""),
        "post_sequence": post_context.get("post_sequence", ""),
        "publication_id": post_context.get("post_id", ""),
        "post_activity_urn": post_context.get("post_activity_urn", ""),
        "post_share_urn": post_context.get("post_share_urn", ""),
        "post_ugc_post_urn": post_context.get("post_ugc_post_urn", ""),
        "post_url": post_context.get("post_url", ""),
        "post_target_url": post_context.get("post_target_url", ""),
        "post_type": post_context.get("post_type", ""),
        "post_published_at": post_context.get("post_published_at", ""),
        "post_published_relative": post_context.get("post_published_relative", ""),
        "post_published_timestamp": post_context.get("post_published_timestamp", ""),
        "post_author_name": author_name,
        "post_author_username": post_context.get("post_author_username", ""),
        "post_author_profile_url": post_context.get("post_author_profile_url", ""),
        "post_total_reactions": post_context.get("post_total_reactions", ""),
        "post_like": post_context.get("post_like", ""),
        "post_support": post_context.get("post_support", ""),
        "post_love": post_context.get("post_love", ""),
        "post_insight": post_context.get("post_insight", ""),
        "post_celebrate": post_context.get("post_celebrate", ""),
        "post_funny": post_context.get("post_funny", ""),
        "post_comments_count_api1": post_context.get("post_comments", ""),
        "post_reposts": post_context.get("post_reposts", ""),
        "post_api2_id": post_context.get("post_api2_id", ""),
        "post_api2_likes": post_context.get("post_api2_likes", ""),
        "post_api2_comments": post_context.get("post_api2_comments", ""),
        "post_api2_shares": post_context.get("post_api2_shares", ""),
        "post_api2_reactions_json": post_context.get("post_api2_reactions_json", "[]"),
        "comments_scraped": comments_scraped,
        "conten": post_context.get("post_text", ""),
    }


def build_comment_output_row(post_context: Dict[str, Any], comment: Dict[str, Any]) -> Dict[str, Any]:
    publication_id = str(post_context.get("post_id") or comment.get("comment_post_id") or "")
    return {
        "run_timestamp_utc": post_context.get("run_timestamp_utc", ""),
        "row_status": post_context.get("row_status", "OK"),
        "source_profile_url": post_context.get("source_profile_url", ""),
        "post_sequence": post_context.get("post_sequence", ""),
        "publication_id": publication_id,
        "post_url": post_context.get("post_url", ""),
        "comment_id": comment.get("comment_id", ""),
        "comment_created_at": comment.get("comment_created_at", ""),
        "comment_created_timestamp": comment.get("comment_created_timestamp", ""),
        "comment_text": comment.get("comment_text", ""),
        "comment_url": comment.get("comment_url", ""),
        "comment_likes": comment.get("comment_likes", ""),
        "comment_comments": comment.get("comment_comments", ""),
        "comment_shares": comment.get("comment_shares", ""),
        "comment_reactions_total": comment.get("comment_reactions_total", ""),
        "comment_reactions_json": comment.get("comment_reactions_json", "[]"),
        "comment_actor_id": comment.get("comment_actor_id", ""),
        "comment_actor_name": comment.get("comment_actor_name", ""),
        "comment_actor_linkedin_url": comment.get("comment_actor_linkedin_url", ""),
        "comment_actor_position": comment.get("comment_actor_position", ""),
        "comment_source": comment.get("comment_source", ""),
    }


def empty_comment_row(source: str = "") -> Dict[str, Any]:
    return {
        "comment_source": source,
        "comment_id": "",
        "comment_post_id": "",
        "comment_url": "",
        "comment_created_at": "",
        "comment_created_timestamp": "",
        "comment_text": "",
        "comment_attributes_json": "[]",
        "comment_query_post_url": "",
        "comment_likes": "",
        "comment_comments": "",
        "comment_shares": "",
        "comment_reactions_total": 0,
        "comment_reactions_json": "[]",
        "comment_pinned": "",
        "comment_contributed": "",
        "comment_edited": "",
        "comment_actor_id": "",
        "comment_actor_name": "",
        "comment_actor_type": "",
        "comment_actor_linkedin_url": "",
        "comment_actor_position": "",
        "comment_actor_author": "",
        "comment_actor_picture_url": "",
    }


def save_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)


def sanitize_excel_value(column: str, value: Any) -> str:
    if value is None:
        text = ""
    elif isinstance(value, bool):
        text = "TRUE" if value else "FALSE"
    else:
        text = str(value)

    # Keep one-line cells so the CSV opens visually ordered in Excel.
    text = text.replace("\r\n", " ").replace("\n", " ").replace("\r", " ").strip()
    text = re.sub(r"\s+", " ", text)

    # Prevent CSV/Excel formula interpretation from external text values.
    if text.startswith(("=", "+", "-", "@")):
        text = "'" + text

    # Preserve long IDs as text (avoid scientific notation).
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
            clean_row = {
                col: sanitize_excel_value(col, row.get(col, "")) for col in COMMENTS_COLUMNS
            }
            writer.writerow(clean_row)


def pipeline() -> int:
    cfg = load_config()
    run_timestamp = now_utc_iso()
    post_rows: List[Dict[str, Any]] = []
    comment_rows: List[Dict[str, Any]] = []

    session = requests.Session()
    session.headers.update({"Content-Type": "application/json"})

    print(f"[INFO] Obteniendo últimos {cfg.posts_limit} posts de {cfg.profile_url}")
    api1_payload = {
        "limit": cfg.posts_limit,
        "username": cfg.profile_url,
    }
    cfg.raw_output_dir.mkdir(parents=True, exist_ok=True)
    base_row_status = "OK"
    try:
        posts = run_actor_sync_get_dataset_items(session, cfg, cfg.actor_posts, api1_payload)
        save_json(cfg.raw_output_dir / "posts_api1.json", posts)
    except Exception as exc:
        cached_posts = load_json_list(cfg.raw_output_dir / "posts_api1.json")
        if not cached_posts:
            raise PipelineError(
                f"No se pudo leer posts de API 1 ni de cache local. Error original: {exc}"
            ) from exc
        print(
            f"[WARN] API 1 no disponible ({exc}). Usando cache local en {cfg.raw_output_dir / 'posts_api1.json'}"
        )
        posts = cached_posts[: cfg.posts_limit]
        base_row_status = "CACHED_API1"

    if not posts:
        print("[WARN] API 1 no devolvió posts.")
        write_posts_csv(cfg.output_posts_csv, post_rows)
        write_comments_csv(cfg.output_comments_csv, comment_rows)
        print(f"[OK] CSV publicaciones vacío en {cfg.output_posts_csv}")
        return 0

    total_comments = 0

    for index, post in enumerate(posts, start=1):
        post_id = extract_post_id(post) or f"post_{index}"
        target_url = build_target_url(post)
        post_context = build_post_context(
            post=post,
            post_index=index,
            target_url=target_url,
            source_profile_url=cfg.profile_url,
            run_timestamp=run_timestamp,
            row_status=base_row_status,
        )

        print(f"[INFO] ({index}/{len(posts)}) Scrapeando comentarios de post {post_id}")
        api2_payload = {
            "includeQuotePosts": cfg.include_quote_posts,
            "includeReposts": cfg.include_reposts,
            "maxComments": cfg.max_comments,
            "maxPosts": 1,
            "maxReactions": cfg.max_reactions,
            "scrapeComments": True,
            "scrapeReactions": cfg.scrape_reactions,
            "targetUrls": [target_url],
        }

        comments: List[Dict[str, Any]] = []
        post_item: Dict[str, Any] = {}

        try:
            api2_items = run_actor_sync_get_dataset_items(session, cfg, cfg.actor_comments, api2_payload)
            save_json(cfg.raw_output_dir / f"post_{index}_{post_id}_api2.json", api2_items)
            comments, post_item = parse_api2_items(api2_items)
            post_context = enrich_post_context_with_api2(post_context, post_item)
        except Exception as exc:  # keep pipeline alive per post
            cached_items = load_cached_api2_items(cfg.raw_output_dir, index, post_id)
            if cached_items:
                print(
                    f"[WARN] API 2 no disponible para post {post_id} ({exc}). Usando cache local.",
                    file=sys.stderr,
                )
                comments, post_item = parse_api2_items(cached_items)
                post_context = enrich_post_context_with_api2(post_context, post_item)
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
