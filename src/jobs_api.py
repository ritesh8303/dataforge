import os
import csv
import json
import boto3
import time
from io import StringIO

s3 = boto3.client("s3")

_cache = {"data": None, "ts": 0}
CACHE_TTL = 300  # 5 minutes
MAX_LIMIT = 2000
# Lambda rejects responses over 6 MB (RequestEntityTooLarge -> API 502).
# Keep a margin for headers and API Gateway encoding.
MAX_BODY_BYTES = 5_500_000

CORS_HEADERS = {
    "Access-Control-Allow-Origin": os.environ.get("ALLOWED_ORIGIN", "*"),
    "Access-Control-Allow-Methods": "GET,OPTIONS",
    "Access-Control-Allow-Headers": "Content-Type",
    "Content-Type": "application/json",
    "Cache-Control": "no-cache, no-store, must-revalidate",
    "Pragma": "no-cache",
}


def _job_work_style(job):
    """Return normalized work_style for a job (remote / hybrid / onsite)."""
    ws = (job.get("work_style") or "").lower().strip()
    if ws in ("remote", "hybrid", "onsite"):
        return ws
    # Legacy rows without work_style: map is_remote only
    if str(job.get("is_remote", "")).lower() == "true":
        return "remote"
    return "onsite"


def _is_options(event):
    method = event.get("requestContext", {}).get("http", {}).get("method") or event.get("httpMethod") or ""
    return method.upper() == "OPTIONS"


def lambda_handler(event, context):
    if _is_options(event):
        return {"statusCode": 200, "headers": CORS_HEADERS, "body": ""}
    try:
        return _handle(event)
    except Exception as e:
        # Return CORS headers on failure too, so the browser surfaces a real
        # error instead of an opaque CORS failure when S3/Gold is unavailable.
        print(f"jobs_api request failed: {e}")
        return {
            "statusCode": 500,
            "headers": CORS_HEADERS,
            "body": json.dumps({"error": "Internal error, please retry shortly."}),
        }


def _handle(event):
    params = event.get("queryStringParameters") or {}
    search = (params.get("search") or params.get("q") or "").lower().strip()
    source = (params.get("source") or "").lower().strip()
    remote = (params.get("remote") or "").lower().strip()
    job_type = (params.get("job_type") or "").lower().strip()
    location = (params.get("location") or params.get("city") or "").lower().strip()
    experience = (params.get("experience") or params.get("employment_type") or "").lower().strip()
    language_req = (params.get("language_req") or "").lower().strip()
    work_style = (params.get("work_style") or "").lower().strip()
    region = (params.get("region") or "").lower().strip()
    field = (params.get("field") or "").lower().strip()
    sort = (params.get("sort") or "newest").lower().strip()
    status = (params.get("status") or "active").lower().strip()

    # Legacy remote=true|false maps to work_style (standard taxonomy)
    if remote in {"true", "remote"} and not work_style:
        work_style = "remote"
    elif remote == "false" and not work_style:
        work_style = "onsite"
    elif remote in {"hybrid", "onsite"} and not work_style:
        work_style = remote

    try:
        requested_limit = int(params.get("limit", 500))
    except (TypeError, ValueError):
        requested_limit = 500
    limit = min(max(requested_limit, 0), MAX_LIMIT)
    try:
        offset = max(int(params.get("offset", 0)), 0)
    except (TypeError, ValueError):
        offset = 0

    cache_key = status
    now = time.time()
    if _cache.get(cache_key) is None or (now - _cache.get(cache_key + "_ts", 0)) > CACHE_TTL:
        bucket = os.environ["GOLD_BUCKET"]
        key = "expired_jobs.csv" if status == "expired" else "all_jobs.csv"
        obj = s3.get_object(Bucket=bucket, Key=key)
        content = obj["Body"].read().decode("utf-8-sig")
        _cache[cache_key] = list(csv.DictReader(StringIO(content)))
        _cache[cache_key + "_ts"] = now

    jobs = _cache[cache_key]

    if search:
        jobs = [
            j
            for j in jobs
            if search in j.get("title", "").lower()
            or search in j.get("company", "").lower()
            or search in j.get("tags", "").lower()
            or search in j.get("location", "").lower()
            or search in j.get("canonical_title_en", "").lower()
            or search in j.get("ai_skills", "").lower()
            or search in j.get("ai_summary", "").lower()
        ]
        # Rank substring hits with BM25 when the query has real tokens.
        try:
            from retrieval import rank_bm25

            ranked = rank_bm25(search, jobs, top_k=min(len(jobs), MAX_LIMIT))
            if ranked:
                jobs = ranked
        except Exception:
            pass
    if location:
        jobs = [j for j in jobs if location in j.get("location", "").lower()]
    if source:
        jobs = [j for j in jobs if j.get("source", "").lower() == source]
    if job_type:
        jobs = [j for j in jobs if job_type in j.get("job_types", "").lower()]
    if experience:
        exp = experience.replace("-", "_")
        if exp in ("early_career", "entry", "entry_level"):
            early = {
                "fresher",
                "junior",
                "trainee_graduate",
                "working_student",
                "internship",
                "thesis",
            }
            jobs = [
                j
                for j in jobs
                if str(j.get("employment_type", "")).lower() in early
                or str(j.get("ai_seniority", "")).lower() in early
                or str(j.get("ai_entry_level", "")).lower() in {"1", "true", "yes"}
                or str(j.get("audience_accept", "")).lower() in {"1", "true", "yes"}
            ]
        elif exp in ("junior", "fresher", "trainee", "graduate"):
            jobs = [
                j
                for j in jobs
                if str(j.get("employment_type", "")).lower() == "fresher"
                or str(j.get("ai_seniority", "")).lower()
                in {"junior", "fresher", "trainee_graduate"}
                or "junior" in j.get("tags", "").lower()
                or "graduate" in j.get("tags", "").lower()
                or "junior / entry level" in j.get("tags", "").lower()
                or "absolvent" in j.get("title", "").lower()
                or "berufseinsteiger" in j.get("title", "").lower()
            ]
        elif exp in ("student", "werkstudent", "working_student"):
            jobs = [
                j
                for j in jobs
                if str(j.get("employment_type", "")).lower() == "working_student"
                or str(j.get("ai_seniority", "")).lower() == "working_student"
                or "working student" in j.get("tags", "").lower()
            ]
        elif exp in ("intern", "internship", "praktikum"):
            jobs = [
                j
                for j in jobs
                if str(j.get("employment_type", "")).lower() == "internship"
                or str(j.get("ai_seniority", "")).lower() == "internship"
                or "internship" in j.get("tags", "").lower()
            ]
        elif exp in ("thesis", "masterarbeit", "bachelorarbeit", "abschlussarbeit"):
            jobs = [
                j
                for j in jobs
                if str(j.get("employment_type", "")).lower() == "thesis"
                or str(j.get("ai_seniority", "")).lower() == "thesis"
                or "master thesis" in j.get("tags", "").lower()
                or "thesis" in j.get("title", "").lower()
            ]
        elif exp == "mid":
            jobs = [
                j
                for j in jobs
                if str(j.get("employment_type", "")).lower() == "mid"
                or str(j.get("ai_seniority", "")).lower() == "mid"
                or "mid-level" in j.get("title", "").lower()
            ]
        elif exp in ("senior", "lead", "staff", "principal"):
            jobs = [
                j
                for j in jobs
                if str(j.get("employment_type", "")).lower() == "senior"
                or str(j.get("ai_seniority", "")).lower() == "senior"
                or any(
                    t in j.get("title", "").lower()
                    for t in ("senior", "lead", "principal", "staff ", " head of")
                )
            ]
    if field:
        field_norm = field.replace("-", "_")
        aliases = {
            "ai": "ai_ml_data_science",
            "ml": "ai_ml_data_science",
            "ai_ml": "ai_ml_data_science",
            "data_science": "ai_ml_data_science",
            "data": "data_engineering",
        }
        field_norm = aliases.get(field_norm, field_norm)
        jobs = [
            j
            for j in jobs
            if field_norm in str(j.get("ai_field", "")).lower()
            or field_norm in str(j.get("ai_field_rule", "")).lower()
            or field_norm in str(j.get("field_rule", "")).lower()
            or field_norm.replace("_", " ") in str(j.get("title", "")).lower()
        ]
    if language_req:
        jobs = [
            j
            for j in jobs
            if j.get("language_requirement", "").lower() == language_req
            or (
                not j.get("language_requirement")
                and language_req == "english_only"
                and (j.get("is_english", "").lower() == "true" or j.get("is_english") is True)
            )
        ]
    if work_style:
        jobs = [j for j in jobs if _job_work_style(j) == work_style]
    if region:
        jobs = [j for j in jobs if j.get("region", "").lower() == region]

    reverse = sort != "oldest"
    jobs = sorted(jobs, key=lambda j: j.get("date_added", ""), reverse=reverse)

    all_jobs = _cache.get(cache_key, [])
    today = __import__("datetime").date.today().isoformat()
    filtered_count = len(jobs)
    page = jobs[offset : offset + limit]
    full_page_count = len(page)
    base_kpis = {
        "total": len(all_jobs),
        "new_today": sum(1 for j in all_jobs if j.get("date_added", "") == today),
        "remote": sum(1 for j in all_jobs if _job_work_style(j) == "remote"),
        "filtered": filtered_count,
        "offset": offset,
        "limit": limit,
        "requested_limit": requested_limit,
    }
    cached_at = _cache.get(cache_key + "_ts", 0)

    def _render(rows):
        returned_count = len(rows)
        kpis = dict(
            base_kpis,
            returned=returned_count,
            truncated=(offset + returned_count) < filtered_count,
            applied_limit=returned_count if returned_count < full_page_count else limit,
            size_capped=returned_count < full_page_count,
        )
        return json.dumps({"jobs": rows, "kpis": kpis, "cached_at": cached_at})

    body = _render(page)
    # Shrink the page until the response fits; callers continue with offset.
    while len(body.encode("utf-8")) > MAX_BODY_BYTES and len(page) > 1:
        ratio = MAX_BODY_BYTES / len(body.encode("utf-8"))
        page = page[: max(1, min(len(page) - 1, int(len(page) * ratio * 0.95)))]
        body = _render(page)

    return {
        "statusCode": 200,
        "headers": CORS_HEADERS,
        "body": body,
    }
