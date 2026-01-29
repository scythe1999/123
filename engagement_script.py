import logging
import time
import random
import json
import unicodedata
import re
import os
from datetime import date, datetime
from typing import Any, Dict, List, Optional, Tuple

import pytz
import requests
import pyodbc
from dateutil import parser

PAGES = [
    {"name": "Mom's Love ES1", "id": "101275806400438", "token_env": "FB_TOKEN_MOMSLOVE"},
    {"name": "Guard-C Plus", "id": "1729160587354025", "token_env": "FB_TOKEN_GUARDCPLUS"},
]

START_DATE = date(2024, 1, 1)
END_DATE = date.today()

GRAPH_API_VERSION = "v24.0"
GRAPH_API_BASE = f"https://graph.facebook.com/{GRAPH_API_VERSION}"

MANILA_TZ = pytz.timezone("Asia/Manila")

BATCH_SIZE = 50
MAX_RETRIES = 5
BACKOFF = 2.0

MAX_MESSAGE_LEN = 2000
MAX_SMALL_TEXT_LEN = 100

# ------------------------------------------------------------
# Metric candidates
# ------------------------------------------------------------
REACH_CANDIDATES = [
    ("reach_total", "post_impressions_unique"),
    ("reach_organic", "post_impressions_organic_unique"),
    ("reach_paid", "post_impressions_paid_unique"),
]

POST_VIEWS_TOTAL_CANDIDATES = [
    "post_media_view",      # ✅ seen working
    "post_media_views",
    "post_views",
]

POST_VIEWS_PAID_CANDIDATES: List[str] = []
POST_VIEWS_ORGANIC_CANDIDATES: List[str] = []

POST_VIDEO_10S_CANDIDATES: List[str] = []  # deprecated
POST_VIDEO_15S_CANDIDATES = ["post_video_views_15s", "post_video_views_15_sec", "post_video_15s_views"]
POST_VIDEO_TOTAL_CANDIDATES = ["post_video_views", "post_video_views_unique", "post_video_complete_views"]

VIDEO_VIDEO_10S_CANDIDATES: List[str] = []  # deprecated
VIDEO_VIDEO_15S_CANDIDATES = ["total_video_15s_views", "total_video_views_15s", "total_video_15_sec_views"]
VIDEO_VIDEO_TOTAL_CANDIDATES = ["total_video_views", "total_video_view"]

# ============================================================
# LOGGING
# ============================================================
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("fb_post_bi")

# ============================================================
# SQL HELPERS
# ============================================================
def _redact_conn_str(conn_str: str) -> str:
    s = re.sub(r"(PWD|PASSWORD)=([^;]+)", r"\1=***", conn_str, flags=re.IGNORECASE)
    s = re.sub(r"(UID)=([^;]+)", r"\1=***", s, flags=re.IGNORECASE)
    return s


def get_db_connection() -> pyodbc.Connection:
    conn_str = os.getenv("DB_CONN_STRING")
    if conn_str:
        logger.info("Connecting to DB using: %s", _redact_conn_str(conn_str))
        return pyodbc.connect(conn_str)

    driver = os.getenv("DB_DRIVER")
    server = os.getenv("DB_SERVER")
    database = os.getenv("DB_NAME")
    trusted_str = os.getenv("DB_TRUSTED_CONNECTION")
    uid = os.getenv("DB_UID")
    pwd = os.getenv("DB_PWD")

    missing = [name for v, name in zip(
        [driver, server, database, trusted_str],
        ["DB_DRIVER", "DB_SERVER", "DB_NAME", "DB_TRUSTED_CONNECTION"]
    ) if not v]

    if missing:
        raise RuntimeError(f"Missing required environment variables: {', '.join(missing)}")

    trusted = trusted_str.lower() in ("yes", "true", "1")

    parts = [
        f"DRIVER={{%s}}" % driver,
        f"SERVER={server}",
        f"DATABASE={database}",
    ]

    if trusted:
        parts.append("Trusted_Connection=yes")
    else:
        if not uid or not pwd:
            raise RuntimeError("DB_UID and DB_PWD must be set if DB_TRUSTED_CONNECTION=no")
        parts.append(f"UID={uid}")
        parts.append(f"PWD={pwd}")

    conn_str = ";".join(parts) + ";"
    logger.info("Connecting to DB using: %s", _redact_conn_str(conn_str))
    return pyodbc.connect(conn_str)


def _truncate(s: Any, max_len: int) -> str:
    if s is None:
        return ""
    s = str(s)
    return s if len(s) <= max_len else s[:max_len]


def _normalize_datetime_for_sql(dt: Optional[datetime]) -> Optional[datetime]:
    if not dt:
        return None
    if dt.tzinfo is not None:
        return dt.replace(tzinfo=None)
    return dt


def _normalize_row_for_db(row: Dict[str, Any]) -> Dict[str, Any]:
    out = dict(row)
    out["message"] = _truncate(out.get("message", ""), MAX_MESSAGE_LEN)
    out["post_type"] = _truncate(out.get("post_type", ""), MAX_SMALL_TEXT_LEN)
    out["visibility_source"] = _truncate(out.get("visibility_source", ""), MAX_SMALL_TEXT_LEN)

    out["post_views_metric_used"] = _truncate(out.get("post_views_metric_used", ""), MAX_SMALL_TEXT_LEN)
    out["video_total_metric_used"] = _truncate(out.get("video_total_metric_used", ""), MAX_SMALL_TEXT_LEN)
    out["video_10s_metric_used"] = _truncate(out.get("video_10s_metric_used", ""), MAX_SMALL_TEXT_LEN)
    out["video_15s_metric_used"] = _truncate(out.get("video_15s_metric_used", ""), MAX_SMALL_TEXT_LEN)

    out["created_time"] = _normalize_datetime_for_sql(out.get("created_time"))
    return out


def insert_posts_to_db(rows: List[Dict[str, Any]], batch_size: int = 200) -> None:
    if not rows:
        return

    COLS = [
        "page_name", "post_id", "created_time", "created_day", "message",
        "likes", "comments", "shares",
        "reach_total", "reach_organic", "reach_paid",
        "post_views_total", "post_views_organic", "post_views_paid",
        "video_views_total", "video_views_10s", "video_views_15s",
        "visibility_source", "views_organic_is_derived",
        "is_video", "post_type",
        "post_views_metric_used", "video_total_metric_used", "video_10s_metric_used", "video_15s_metric_used",
    ]

    norm_rows = [_normalize_row_for_db(r) for r in rows]

    conn = get_db_connection()
    cur = conn.cursor()
    total_upserted = 0

    cur.execute("""
    IF OBJECT_ID('tempdb..#FB_PagePostEngagementStage') IS NOT NULL
        DROP TABLE #FB_PagePostEngagementStage;

    CREATE TABLE #FB_PagePostEngagementStage
    (
        page_name NVARCHAR(150) NOT NULL,
        post_id NVARCHAR(50) NOT NULL,
        created_time DATETIME2(0) NULL,
        created_day DATE NULL,
        message NVARCHAR(MAX) NULL,

        likes INT NOT NULL,
        comments INT NOT NULL,
        shares INT NOT NULL,

        reach_total INT NOT NULL,
        reach_organic INT NOT NULL,
        reach_paid INT NOT NULL,

        post_views_total INT NOT NULL,
        post_views_organic INT NOT NULL,
        post_views_paid INT NOT NULL,

        video_views_total INT NOT NULL,
        video_views_10s INT NOT NULL,
        video_views_15s INT NOT NULL,

        visibility_source NVARCHAR(30) NOT NULL,
        views_organic_is_derived BIT NOT NULL,

        is_video BIT NOT NULL,
        post_type NVARCHAR(50) NULL,

        post_views_metric_used NVARCHAR(100) NULL,
        video_total_metric_used NVARCHAR(100) NULL,
        video_10s_metric_used NVARCHAR(100) NULL,
        video_15s_metric_used NVARCHAR(100) NULL
    );
    """)
    conn.commit()

    insert_stage_sql = f"""
    INSERT INTO #FB_PagePostEngagementStage ({", ".join(COLS)})
    VALUES ({", ".join(["?"] * len(COLS))})
    """

    merge_sql = """
    MERGE dbo.FB_PagePostEngagement AS target
    USING #FB_PagePostEngagementStage AS source
      ON target.post_id = source.post_id
    WHEN MATCHED THEN
      UPDATE SET
        target.page_name = source.page_name,
        target.created_time = source.created_time,
        target.created_day = source.created_day,
        target.message = source.message,
        target.likes = source.likes,
        target.comments = source.comments,
        target.shares = source.shares,
        target.reach_total = source.reach_total,
        target.reach_organic = source.reach_organic,
        target.reach_paid = source.reach_paid,
        target.post_views_total = source.post_views_total,
        target.post_views_organic = source.post_views_organic,
        target.post_views_paid = source.post_views_paid,
        target.video_views_total = source.video_views_total,
        target.video_views_10s = source.video_views_10s,
        target.video_views_15s = source.video_views_15s,
        target.visibility_source = source.visibility_source,
        target.views_organic_is_derived = source.views_organic_is_derived,
        target.is_video = source.is_video,
        target.post_type = source.post_type,
        target.post_views_metric_used = source.post_views_metric_used,
        target.video_total_metric_used = source.video_total_metric_used,
        target.video_10s_metric_used = source.video_10s_metric_used,
        target.video_15s_metric_used = source.video_15s_metric_used
    WHEN NOT MATCHED BY TARGET THEN
      INSERT (
        page_name, post_id, created_time, created_day, message,
        likes, comments, shares,
        reach_total, reach_organic, reach_paid,
        post_views_total, post_views_organic, post_views_paid,
        video_views_total, video_views_10s, video_views_15s,
        visibility_source, views_organic_is_derived,
        is_video, post_type,
        post_views_metric_used, video_total_metric_used, video_10s_metric_used, video_15s_metric_used
      )
      VALUES (
        source.page_name, source.post_id, source.created_time, source.created_day, source.message,
        source.likes, source.comments, source.shares,
        source.reach_total, source.reach_organic, source.reach_paid,
        source.post_views_total, source.post_views_organic, source.post_views_paid,
        source.video_views_total, source.video_views_10s, source.video_views_15s,
        source.visibility_source, source.views_organic_is_derived,
        source.is_video, source.post_type,
        source.post_views_metric_used, source.video_total_metric_used, source.video_10s_metric_used, source.video_15s_metric_used
      );
    """

    try:
        for i in range(0, len(norm_rows), batch_size):
            batch = norm_rows[i:i + batch_size]

            cur.execute("TRUNCATE TABLE #FB_PagePostEngagementStage;")
            conn.commit()

            params = []
            for r in batch:
                params.append([r.get(c) for c in COLS])

            cur.executemany(insert_stage_sql, params)
            conn.commit()

            cur.execute(merge_sql)
            conn.commit()

            total_upserted += len(batch)
            logger.info("✅ Batch inserted/updated: %d rows (total so far: %d)", len(batch), total_upserted)

    except pyodbc.Error as e:
        conn.rollback()
        logger.error("❌ Insert/Merge failed: %s", e)
        raise
    finally:
        try:
            cur.execute("DROP TABLE IF EXISTS #FB_PagePostEngagementStage;")
            conn.commit()
        except Exception:
            pass
        cur.close()
        conn.close()

    logger.info("🎯 Total inserted/updated rows: %d", total_upserted)

# ============================================================
# TEXT HELPERS
# ============================================================
def clean_message(msg: str) -> str:
    if not msg:
        return ""
    msg = unicodedata.normalize("NFKC", msg)
    msg = msg.replace("\n", " ").strip()
    msg = re.sub(r"\s+", " ", msg)
    return msg

def get_token_from_env(var_name: str) -> str:
    return (os.getenv(var_name) or "").strip()

def looks_like_missing_token(token: str) -> bool:
    t = (token or "").strip()
    return (not t) or (len(t) < 30)

# ============================================================
# FB CLIENT
# ============================================================
class FBClient:
    """
    Fix applied:
      - Force period=lifetime in metric probing + batch insights fetch
      - Safer value extraction if ever magkaroon ng series (multiple values)
    """
    def __init__(self, access_token: str) -> None:
        self.access_token = (access_token or "").strip()
        self.session = requests.Session()
        self._cap_cache: Dict[str, Any] = {}

    def _get(self, url: str, params: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        params = dict(params or {}, access_token=self.access_token)
        for attempt in range(1, MAX_RETRIES + 1):
            try:
                resp = self.session.get(url, params=params, timeout=90)
                if resp.status_code == 200:
                    return resp.json()

                if resp.status_code in (400, 401, 403, 404):
                    logger.debug("Permanent error %s: %s", resp.status_code, resp.text[:500])
                    return resp.json() if resp.headers.get("content-type", "").startswith("application/json") else {}

                logger.warning("Transient error %s [%d], attempt %d", url, resp.status_code, attempt)
            except requests.RequestException as exc:
                logger.warning("Request failed (%s), attempt %d", exc, attempt)

            sleep_time = BACKOFF * (2 ** (attempt - 1)) + random.uniform(0, 1)
            time.sleep(sleep_time)

        logger.error("Max retries exceeded for %s", url)
        return {}

    def _batch(self, relative_urls: List[str]) -> List[Dict[str, Any]]:
        payload = [{"method": "GET", "relative_url": ru} for ru in relative_urls]
        resp = self.session.post(
            GRAPH_API_BASE,
            data={"access_token": self.access_token, "batch": json.dumps(payload)},
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            timeout=90,
        )
        if resp.status_code != 200:
            raise requests.RequestException(f"Batch status {resp.status_code}: {resp.text[:500]}")
        return resp.json()

    def token_healthcheck(self) -> bool:
        data = self._get(f"{GRAPH_API_BASE}/me", params={"fields": "id,name"})
        return bool(data and data.get("id"))

    def verify_page_access(self, page_id: str) -> bool:
        data = self._get(f"{GRAPH_API_BASE}/{page_id}", params={"fields": "id,name"})
        return bool(data and data.get("id"))

    def get_posts(self, page_id: str, since: str, until: str) -> List[Dict[str, Any]]:
        url = f"{GRAPH_API_BASE}/{page_id}/posts"
        params = {
            "fields": "id,created_time,message,"
                      "reactions.summary(total_count).limit(0),"
                      "comments.summary(total_count).limit(0),"
                      "shares",
            "since": since,
            "until": until,
            "limit": 100,
        }

        posts: List[Dict[str, Any]] = []
        while url:
            data = self._get(url, params)
            if not data or "data" not in data:
                break
            posts.extend(data.get("data", []))
            url = data.get("paging", {}).get("next")
            params = {}
        return posts

    def get_post_media_info_batch(self, post_ids: List[str]) -> Dict[str, Dict[str, Any]]:
        out = {pid: {"is_video": 0, "post_type": "", "video_id": ""} for pid in post_ids}

        for i in range(0, len(post_ids), BATCH_SIZE):
            chunk = post_ids[i:i + BATCH_SIZE]
            results = self._batch([f"{pid}?fields=attachments{{media_type,target}}" for pid in chunk])

            for pid, res in zip(chunk, results):
                body_raw = res.get("body", "{}")
                try:
                    body = json.loads(body_raw)
                except Exception:
                    continue
                if isinstance(body, dict) and body.get("error"):
                    continue

                atts = (body.get("attachments", {}) or {}).get("data", []) or []
                media_type = ""
                video_id = ""
                if atts and isinstance(atts, list):
                    a0 = atts[0] or {}
                    media_type = (a0.get("media_type") or "").lower()
                    tgt = a0.get("target") or {}
                    video_id = str(tgt.get("id") or "")

                out[pid]["post_type"] = media_type or ""
                out[pid]["is_video"] = 1 if "video" in (media_type or "") else 0
                out[pid]["video_id"] = video_id

            time.sleep(0.2)

        return out

    # QUIET metric validation: do not spam ERROR logs for #100 invalid metric
    def _metric_valid(self, object_id: str, edge: str, metric: str) -> bool:
        # ✅ FIX: force lifetime para single value + consistent comparisons
        data = self._get(
            f"{GRAPH_API_BASE}/{object_id}/{edge}",
            params={"metric": metric, "period": "lifetime"},
        )

        if not data:
            return False

        if isinstance(data, dict) and data.get("error"):
            err = data["error"]
            msg = str(err.get("message", ""))
            code = err.get("code")
            if code == 100 or "valid insights metric" in msg.lower():
                logger.debug("Metric not supported: %s/%s metric=%s", object_id, edge, metric)
                return False
            return False

        return "data" in data

    def _pick_first_valid(self, object_id: str, edge: str, candidates: List[str]) -> str:
        for m in candidates:
            if self._metric_valid(object_id, edge, m):
                return m
        return ""

    def detect_capabilities(self, sample_post_id: str, sample_video_id: str) -> Dict[str, Any]:
        if self._cap_cache:
            return self._cap_cache

        cap: Dict[str, Any] = {
            "reach_metrics": {},
            "post_views_total_metric": "",
            "post_views_paid_metric": "",
            "post_views_organic_metric": "",
            "video_source": "none",
            "video_total_metric": "",
            "video_10s_metric": "",
            "video_15s_metric": "",
        }

        for col, metric in REACH_CANDIDATES:
            if self._metric_valid(sample_post_id, "insights", metric):
                cap["reach_metrics"][col] = metric

        cap["post_views_total_metric"] = self._pick_first_valid(sample_post_id, "insights", POST_VIEWS_TOTAL_CANDIDATES)
        cap["post_views_paid_metric"] = self._pick_first_valid(sample_post_id, "insights", POST_VIEWS_PAID_CANDIDATES)
        cap["post_views_organic_metric"] = self._pick_first_valid(sample_post_id, "insights", POST_VIEWS_ORGANIC_CANDIDATES)

        v_total_post = self._pick_first_valid(sample_post_id, "insights", POST_VIDEO_TOTAL_CANDIDATES)
        v10_post = self._pick_first_valid(sample_post_id, "insights", POST_VIDEO_10S_CANDIDATES)
        v15_post = self._pick_first_valid(sample_post_id, "insights", POST_VIDEO_15S_CANDIDATES)

        if any([v_total_post, v10_post, v15_post]):
            cap["video_source"] = "post_insights"
            cap["video_total_metric"] = v_total_post
            cap["video_10s_metric"] = v10_post
            cap["video_15s_metric"] = v15_post
        else:
            if sample_video_id:
                v_total_vid = self._pick_first_valid(sample_video_id, "video_insights", VIDEO_VIDEO_TOTAL_CANDIDATES)
                v10_vid = self._pick_first_valid(sample_video_id, "video_insights", VIDEO_VIDEO_10S_CANDIDATES)
                v15_vid = self._pick_first_valid(sample_video_id, "video_insights", VIDEO_VIDEO_15S_CANDIDATES)

                if any([v_total_vid, v10_vid, v15_vid]):
                    cap["video_source"] = "video_insights"
                    cap["video_total_metric"] = v_total_vid
                    cap["video_10s_metric"] = v10_vid
                    cap["video_15s_metric"] = v15_vid

        self._cap_cache = cap
        logger.info("✅ Detected capabilities: %s", cap)
        return cap

    def _extract_numeric_value(self, values_list: Any) -> int:
        """
        Insights sometimes return a list of {value, end_time}.
        With period=lifetime, usually len==1.
        Safety: if len>1, use MAX of numeric values (prevents paid>total due to "first-day" pick).
        """
        if not isinstance(values_list, list) or not values_list:
            return 0

        nums: List[int] = []
        for v in values_list:
            if not isinstance(v, dict):
                continue
            raw = v.get("value", 0)

            # If value is a dict breakdown, we can't safely sum; keep 0
            if isinstance(raw, dict):
                continue

            try:
                nums.append(int(raw) if raw is not None else 0)
            except Exception:
                nums.append(0)

        return max(nums) if nums else 0

    def _batch_fetch_metrics(
        self,
        object_ids: List[str],
        edge: str,
        metrics_csv: str
    ) -> Tuple[Dict[str, Dict[str, int]], Dict[str, str]]:
        values_map: Dict[str, Dict[str, int]] = {}
        error_map: Dict[str, str] = {}

        # ✅ FIX: force lifetime in batch fetch too
        results = self._batch([f"{oid}/{edge}?metric={metrics_csv}&period=lifetime" for oid in object_ids])

        for oid, res in zip(object_ids, results):
            values_map[oid] = {}
            body_raw = res.get("body", "{}")
            try:
                body = json.loads(body_raw)
            except Exception as e:
                error_map[oid] = f"parse_error: {e}"
                continue

            if isinstance(body, dict) and "error" in body:
                error_map[oid] = str(body.get("error", {}))
                continue

            data = body.get("data", []) if isinstance(body, dict) else []
            for m in data:
                name = m.get("name")
                vals = m.get("values", [])
                val_int = self._extract_numeric_value(vals)
                if name:
                    values_map[oid][name] = val_int

        return values_map, error_map

    def fetch_post_metrics(self, post_ids: List[str], cap: Dict[str, Any]) -> Dict[str, Dict[str, int]]:
        out = {
            pid: {
                "reach_total": 0, "reach_organic": 0, "reach_paid": 0,
                "post_views_total": 0, "post_views_paid": 0, "post_views_organic": 0,
            }
            for pid in post_ids
        }

        wanted = set(cap.get("reach_metrics", {}).values())
        for k in ["post_views_total_metric", "post_views_paid_metric", "post_views_organic_metric"]:
            m = cap.get(k, "")
            if m:
                wanted.add(m)

        wanted = [m for m in wanted if m]
        if not wanted:
            logger.warning("⚠️ No valid post insights metrics detected (reach/views). Storing zeros.")
            return out

        metrics_csv = ",".join(sorted(wanted))

        for i in range(0, len(post_ids), BATCH_SIZE):
            chunk = post_ids[i:i + BATCH_SIZE]
            vm, em = self._batch_fetch_metrics(chunk, "insights", metrics_csv)
            if chunk and chunk[0] in em:
                logger.warning("Post insights sample error: %s", em[chunk[0]])

            for pid in chunk:
                mv = vm.get(pid, {}) or {}
                for col, metric in cap.get("reach_metrics", {}).items():
                    out[pid][col] = mv.get(metric, 0)

                mt = cap.get("post_views_total_metric", "")
                mp = cap.get("post_views_paid_metric", "")
                mo = cap.get("post_views_organic_metric", "")

                out[pid]["post_views_total"] = mv.get(mt, 0) if mt else 0
                out[pid]["post_views_paid"] = mv.get(mp, 0) if mp else 0
                out[pid]["post_views_organic"] = mv.get(mo, 0) if mo else 0

                # Optional: sanity guard (log only)
                rt = out[pid]["reach_total"]
                rp = out[pid]["reach_paid"]
                ro = out[pid]["reach_organic"]
                if rt and (rp > rt or ro > rt):
                    logger.warning(
                        "⚠️ Reach mismatch post=%s total=%d paid=%d organic=%d (check metric definitions/permissions)",
                        pid, rt, rp, ro
                    )

            time.sleep(0.2)

        return out

    def fetch_video_metrics(
        self,
        post_ids: List[str],
        media_info_map: Dict[str, Dict[str, Any]],
        cap: Dict[str, Any]
    ) -> Dict[str, Dict[str, int]]:
        out = {pid: {"video_views_total": 0, "video_views_10s": 0, "video_views_15s": 0} for pid in post_ids}

        src = cap.get("video_source", "none")
        m_total = cap.get("video_total_metric", "")
        m10 = cap.get("video_10s_metric", "")
        m15 = cap.get("video_15s_metric", "")

        video_posts = [pid for pid in post_ids if int(media_info_map.get(pid, {}).get("is_video", 0)) == 1]

        if src == "none" or (not m_total and not m10 and not m15) or not video_posts:
            logger.warning("⚠️ No valid video metrics detected (total/15s) or no video posts. Storing zeros.")
            return out

        metrics_csv = ",".join([m for m in [m_total, m10, m15] if m])

        if src == "post_insights":
            for i in range(0, len(video_posts), BATCH_SIZE):
                chunk = video_posts[i:i + BATCH_SIZE]
                vm, em = self._batch_fetch_metrics(chunk, "insights", metrics_csv)
                if chunk and chunk[0] in em:
                    logger.warning("Video (post_insights) sample error: %s", em[chunk[0]])

                for pid in chunk:
                    mv = vm.get(pid, {}) or {}
                    out[pid]["video_views_total"] = mv.get(m_total, 0) if m_total else 0
                    out[pid]["video_views_10s"] = mv.get(m10, 0) if m10 else 0
                    out[pid]["video_views_15s"] = mv.get(m15, 0) if m15 else 0

                time.sleep(0.2)

            return out

        post_to_vid = {pid: str(media_info_map.get(pid, {}).get("video_id") or "") for pid in video_posts}
        video_ids = [vid for vid in post_to_vid.values() if vid]

        if not video_ids:
            logger.warning("⚠️ video_insights selected but no video_id found. Storing zeros.")
            return out

        for i in range(0, len(video_ids), BATCH_SIZE):
            chunk_vids = video_ids[i:i + BATCH_SIZE]
            vm, em = self._batch_fetch_metrics(chunk_vids, "video_insights", metrics_csv)
            if chunk_vids and chunk_vids[0] in em:
                logger.warning("Video (video_insights) sample error: %s", em[chunk_vids[0]])

            for pid, vid in post_to_vid.items():
                if vid in chunk_vids:
                    mv = vm.get(vid, {}) or {}
                    out[pid]["video_views_total"] = mv.get(m_total, 0) if m_total else 0
                    out[pid]["video_views_10s"] = mv.get(m10, 0) if m10 else 0
                    out[pid]["video_views_15s"] = mv.get(m15, 0) if m15 else 0

            time.sleep(0.2)

        return out

# ============================================================
# MAIN
# ============================================================
def main() -> None:
    since_str = START_DATE.isoformat()
    until_str = END_DATE.isoformat()

    all_rows: List[Dict[str, Any]] = []

    for page in PAGES:
        page_name = page.get("name", "Unknown Page")
        page_id = (page.get("id") or "").strip()
        token = get_token_from_env(page.get("token_env", ""))

        if not page_id:
            logger.error("❌ Missing page id for %s", page_name)
            continue

        if looks_like_missing_token(token):
            logger.error("❌ Missing token env var for %s. Set %s", page_name, page.get("token_env"))
            continue

        logger.info("Fetching posts for %s (%s → %s) using %s", page_name, since_str, until_str, GRAPH_API_VERSION)
        client = FBClient(token)

        if not client.token_healthcheck():
            logger.error("❌ Token healthcheck failed for %s. Likely invalid/expired token.", page_name)
            continue

        if not client.verify_page_access(page_id):
            logger.error("❌ Token cannot access page %s (%s). Wrong token/page pair or missing permissions.", page_name, page_id)
            continue

        posts = client.get_posts(page_id, since_str, until_str)
        logger.info("Found %d posts for %s", len(posts), page_name)
        if not posts:
            continue

        post_ids = [p.get("id", "") for p in posts if p.get("id")]

        media_info_map = client.get_post_media_info_batch(post_ids)

        video_post_ids = [pid for pid in post_ids if int(media_info_map.get(pid, {}).get("is_video", 0)) == 1]
        sample_post_id = video_post_ids[0] if video_post_ids else post_ids[0]
        sample_video_id = str(media_info_map.get(sample_post_id, {}).get("video_id") or "")

        cap = client.detect_capabilities(sample_post_id, sample_video_id)

        post_metrics_map = client.fetch_post_metrics(post_ids, cap)
        video_metrics_map = client.fetch_video_metrics(post_ids, media_info_map, cap)

        post_views_metric_used = cap.get("post_views_total_metric", "") or ""
        video_total_metric_used = cap.get("video_total_metric", "") or ""
        video_10s_metric_used = cap.get("video_10s_metric", "") or ""
        video_15s_metric_used = cap.get("video_15s_metric", "") or ""

        for post in posts:
            post_id = post.get("id", "")
            created_time_str = post.get("created_time", "")

            try:
                created_time_utc = parser.isoparse(created_time_str) if created_time_str else None
            except Exception:
                logger.warning("Failed to parse created_time %s", created_time_str)
                created_time_utc = None

            if created_time_utc:
                created_time = created_time_utc.astimezone(MANILA_TZ)
                created_day = created_time.date()
            else:
                created_time, created_day = None, None

            message = clean_message(post.get("message", ""))
            likes = post.get("reactions", {}).get("summary", {}).get("total_count", 0)
            comments = post.get("comments", {}).get("summary", {}).get("total_count", 0)
            shares = post.get("shares", {}).get("count", 0)

            mi = media_info_map.get(post_id, {"is_video": 0, "post_type": "", "video_id": ""})
            pm = post_metrics_map.get(post_id, {
                "reach_total": 0, "reach_organic": 0, "reach_paid": 0,
                "post_views_total": 0, "post_views_paid": 0, "post_views_organic": 0,
            })
            vm = video_metrics_map.get(post_id, {"video_views_total": 0, "video_views_10s": 0, "video_views_15s": 0})

            views_organic_is_derived = 0
            post_views_organic = int(pm.get("post_views_organic", 0))
            if post_views_organic == 0 and pm.get("post_views_total", 0) and pm.get("post_views_paid", 0):
                if pm["post_views_total"] >= pm["post_views_paid"]:
                    post_views_organic = pm["post_views_total"] - pm["post_views_paid"]
                    views_organic_is_derived = 1

            has_post_views = any(int(pm.get(k, 0)) for k in ("post_views_total", "post_views_paid", "post_views_organic"))
            has_reach = any(int(pm.get(k, 0)) for k in ("reach_total", "reach_organic", "reach_paid"))
            has_video = any(int(vm.get(k, 0)) for k in ("video_views_total", "video_views_10s", "video_views_15s"))

            if has_post_views:
                visibility_source = "post_views"
            elif has_reach:
                visibility_source = "reach"
            elif has_video:
                visibility_source = "video_metrics"
            else:
                visibility_source = "none"

            all_rows.append({
                "page_name": page_name,
                "post_id": post_id,
                "created_time": created_time,
                "created_day": created_day,
                "message": message,
                "likes": int(likes),
                "comments": int(comments),
                "shares": int(shares),

                "reach_total": int(pm.get("reach_total", 0)),
                "reach_organic": int(pm.get("reach_organic", 0)),
                "reach_paid": int(pm.get("reach_paid", 0)),

                "post_views_total": int(pm.get("post_views_total", 0)),
                "post_views_paid": int(pm.get("post_views_paid", 0)),
                "post_views_organic": int(post_views_organic),

                "video_views_total": int(vm.get("video_views_total", 0)),
                "video_views_10s": int(vm.get("video_views_10s", 0)),
                "video_views_15s": int(vm.get("video_views_15s", 0)),

                "visibility_source": visibility_source,
                "views_organic_is_derived": int(views_organic_is_derived),

                "is_video": int(mi.get("is_video", 0)),
                "post_type": str(mi.get("post_type", "")),

                "post_views_metric_used": post_views_metric_used,
                "video_total_metric_used": video_total_metric_used,
                "video_10s_metric_used": video_10s_metric_used,
                "video_15s_metric_used": video_15s_metric_used,
            })

    logger.info("Total rows collected: %d", len(all_rows))
    if not all_rows:
        logger.info("✅ No posts to insert/update.")
        return

    insert_posts_to_db(all_rows)
    logger.info("✅ Data successfully inserted/updated in the database.")

if __name__ == "__main__":
    main()
