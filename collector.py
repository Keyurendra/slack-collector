import hashlib
import json
import logging
import os
import signal
import sys
import time

from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests
from dotenv import load_dotenv

load_dotenv()

SLACK_TOKEN = os.getenv("SLACK_TOKEN")
SLACK_API_URL = os.getenv("SLACK_API_URL", "https://slack.com/api/team.accessLogs")

MAX_EVENTS_PER_PAGE = int(os.getenv("MAX_EVENTS_PER_PAGE", "100"))
MAX_EVENTS_PER_POLL = int(os.getenv("MAX_EVENTS_PER_POLL", "10000"))
MAX_PAGES_PER_POLL = int(os.getenv("MAX_PAGES_PER_POLL", "100"))

POLL_INTERVAL_SECONDS = int(os.getenv("POLL_INTERVAL_SECONDS", "120"))
OVERLAP_SECONDS = int(os.getenv("OVERLAP_SECONDS", str(POLL_INTERVAL_SECONDS)))

REQUEST_TIMEOUT = int(os.getenv("REQUEST_TIMEOUT_SECONDS", "30"))
MAX_RETRIES = int(os.getenv("MAX_RETRIES", "5"))

CHECKPOINT_FILE = Path(os.getenv("CHECKPOINT_FILE", "data/checkpoint.json"))
ALLOY_URL = os.getenv("ALLOY_URL", "http://localhost:8080/loki/api/v1/raw")

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(message)s",
)

logger = logging.getLogger("slack-access-logs-collector")

shutdown_requested = False

def handle_shutdown(signum, frame):
    global shutdown_requested
    logger.info("Shutdown signal received. Stopping collector gracefully...")
    shutdown_requested = True

signal.signal(signal.SIGTERM, handle_shutdown)
signal.signal(signal.SIGINT, handle_shutdown)

def validate_configuration():
    missing = []

    if not SLACK_TOKEN:
        missing.append("SLACK_TOKEN")
    if not SLACK_API_URL:
        missing.append("SLACK_API_URL")
    if not ALLOY_URL:
        missing.append("ALLOY_URL")

    if missing:
        logger.error("Missing required configuration: %s", ", ".join(missing))
        sys.exit(1)

    if MAX_EVENTS_PER_PAGE <= 0:
        logger.error("MAX_EVENTS_PER_PAGE must be > 0")
        sys.exit(1)

    if MAX_EVENTS_PER_PAGE >= 1000:
        logger.error("MAX_EVENTS_PER_PAGE must be less than 1000 when using cursor-based pagination")
        sys.exit(1)

    if MAX_EVENTS_PER_POLL <= 0:
        logger.error("MAX_EVENTS_PER_POLL must be > 0")
        sys.exit(1)

    if MAX_PAGES_PER_POLL <= 0:
        logger.error("MAX_PAGES_PER_POLL must be > 0")
        sys.exit(1)

    if REQUEST_TIMEOUT <= 0:
        logger.error("REQUEST_TIMEOUT_SECONDS must be > 0")
        sys.exit(1)

    if MAX_RETRIES <= 0:
        logger.error("MAX_RETRIES must be > 0")
        sys.exit(1)

    if POLL_INTERVAL_SECONDS <= 0:
        logger.error("POLL_INTERVAL_SECONDS must be > 0")
        sys.exit(1)

    if OVERLAP_SECONDS < 0:
        logger.error("OVERLAP_SECONDS cannot be negative")
        sys.exit(1)

    ensure_checkpoint_directory()

session = requests.Session()
session.headers.update({
    "Authorization": f"Bearer {SLACK_TOKEN}",
    "Accept": "application/json",
})

def ensure_checkpoint_directory():
    CHECKPOINT_FILE.parent.mkdir(parents=True, exist_ok=True)

def create_empty_checkpoint():
    return {
        "last_timestamp": None,
        "processed_event_ids": {},
    }

def load_checkpoint():
    if not CHECKPOINT_FILE.exists():
        logger.info("No checkpoint found. Starting fresh.")
        return create_empty_checkpoint()

    try:
        with CHECKPOINT_FILE.open("r", encoding="utf-8") as file:
            checkpoint = json.load(file)
    except (json.JSONDecodeError, OSError) as exc:
        logger.error("Failed to load checkpoint: %s", exc)
        raise

    if not isinstance(checkpoint, dict):
        logger.warning("Invalid checkpoint format. Starting fresh.")
        return create_empty_checkpoint()

    last_timestamp = checkpoint.get("last_timestamp")
    processed_event_ids = checkpoint.get("processed_event_ids", {})

    if not isinstance(processed_event_ids, dict):
        processed_event_ids = {}

    logger.info("Checkpoint loaded | last_timestamp=%s | processed=%s",
                last_timestamp, len(processed_event_ids))

    return {
        "last_timestamp": last_timestamp,
        "processed_event_ids": processed_event_ids,
    }

def save_checkpoint(checkpoint):
    ensure_checkpoint_directory()

    temporary_file = CHECKPOINT_FILE.with_suffix(".tmp")

    try:
        with temporary_file.open("w", encoding="utf-8") as file:
            json.dump(checkpoint, file, indent=2, sort_keys=True)
            file.flush()
            os.fsync(file.fileno())

        os.replace(temporary_file, CHECKPOINT_FILE)

    except Exception:
        try:
            temporary_file.unlink(missing_ok=True)
        except OSError:
            pass
        raise

def sleep_with_shutdown(seconds):
    end_time = time.monotonic() + seconds

    while time.monotonic() < end_time and not shutdown_requested:
        remaining = end_time - time.monotonic()
        time.sleep(min(1, max(0, remaining)))

def request_with_retry(method, url, **kwargs):
    last_exception = None

    for attempt in range(1, MAX_RETRIES + 1):
        if shutdown_requested:
            return None

        try:
            response = session.request(method, url, **kwargs)

            if response.ok:
                return response

            if response.status_code in (408, 429, 500, 502, 503, 504):
                retry_after = response.headers.get("Retry-After")

                if retry_after:
                    try:
                        delay = min(int(retry_after), 60)
                    except (ValueError, TypeError):
                        delay = min(2 ** (attempt - 1), 60)
                else:
                    delay = min(2 ** (attempt - 1), 60)

                logger.warning("HTTP temporary error | status=%s | attempt=%s/%s | retry_in=%ss",
                               response.status_code, attempt, MAX_RETRIES, delay)

                if attempt < MAX_RETRIES:
                    sleep_with_shutdown(delay)
                    continue

            response.raise_for_status()

        except requests.RequestException as exc:
            last_exception = exc

            delay = min(2 ** (attempt - 1), 60)

            logger.warning("HTTP request failed | attempt=%s/%s | error=%s | retry_in=%ss",
                           attempt, MAX_RETRIES, exc, delay)

            if attempt < MAX_RETRIES:
                sleep_with_shutdown(delay)
                continue

    if last_exception:
        raise last_exception

    raise RuntimeError(f"Request failed after {MAX_RETRIES} retries: {url}")

def get_event_timestamp(event):
    timestamp = event.get("date_last")

    if timestamp is None:
        return None

    try:
        return int(timestamp)
    except (TypeError, ValueError):
        return None

def datetime_from_timestamp(timestamp):
    return datetime.fromtimestamp(int(timestamp), tz=timezone.utc)

def timestamp_to_string(timestamp):
    return datetime_from_timestamp(timestamp).isoformat()

def get_poll_window(checkpoint):
    now = datetime.now(timezone.utc)
    last_timestamp = checkpoint.get("last_timestamp")

    if last_timestamp is None:
        start_time = now - timedelta(seconds=POLL_INTERVAL_SECONDS)
        logger.debug("Initial poll | start=%s | end=%s", start_time.isoformat(), now.isoformat())
        return start_time, now

    try:
        checkpoint_datetime = datetime_from_timestamp(last_timestamp)
    except (TypeError, ValueError, OverflowError):
        logger.warning("Invalid checkpoint timestamp=%s | starting fresh", last_timestamp)
        start_time = now - timedelta(seconds=POLL_INTERVAL_SECONDS)
        return start_time, now

    start_time = checkpoint_datetime - timedelta(seconds=OVERLAP_SECONDS)

    logger.debug("Poll window | checkpoint=%s | start=%s | end=%s",
                checkpoint_datetime.isoformat(), start_time.isoformat(), now.isoformat())

    return start_time, now

def fetch_page(cursor=None, before=None):
    params = {
        "limit": MAX_EVENTS_PER_PAGE,
    }

    if cursor:
        params["cursor"] = cursor

    if before is not None:
        params["before"] = int(before)

    logger.debug("Fetching Slack logs | cursor=%s | before=%s | limit=%s",
                cursor or "<initial>", before if before is not None else "now", MAX_EVENTS_PER_PAGE)

    response = request_with_retry("GET", SLACK_API_URL, params=params, timeout=REQUEST_TIMEOUT)

    if response is None:
        raise RuntimeError("Shutdown requested while fetching Slack logs")

    data = response.json()

    if not data.get("ok"):
        raise RuntimeError(f"Slack API error: {data.get('error')}")

    events = data.get("logins", [])
    metadata = data.get("response_metadata", {})
    next_cursor = metadata.get("next_cursor")

    logger.debug("Slack page received | events=%s | next_cursor=%s",
                len(events), "present" if next_cursor else "none")

    return events, next_cursor

def fetch_events_for_window(start_time, end_time):
    start_timestamp = int(start_time.timestamp())
    end_timestamp = int(end_time.timestamp())

    all_events = []
    cursor = None
    page_number = 0
    total_events = 0
    limit_reached = False

    while not shutdown_requested and page_number < MAX_PAGES_PER_POLL and total_events < MAX_EVENTS_PER_POLL:
        page_number += 1

        events, next_cursor = fetch_page(
            cursor=cursor,
            before=end_timestamp,
        )

        all_events.extend(events)
        total_events += len(events)

        logger.debug("Pagination | page=%s | events=%s | total=%s",
                    page_number, len(events), total_events)

        if not next_cursor:
            break

        cursor = next_cursor

        timestamps = [get_event_timestamp(event) for event in events if get_event_timestamp(event) is not None]

        if timestamps and min(timestamps) < start_timestamp:
            logger.debug("Reached records older than poll window | oldest=%s | window_start=%s",
                        timestamp_to_string(min(timestamps)), start_time.isoformat())
            break

    if page_number >= MAX_PAGES_PER_POLL:
        logger.warning("Reached MAX_PAGES_PER_POLL limit (%s)", MAX_PAGES_PER_POLL)
        limit_reached = True

    if total_events >= MAX_EVENTS_PER_POLL:
        logger.warning("Reached MAX_EVENTS_PER_POLL limit (%s)", MAX_EVENTS_PER_POLL)
        limit_reached = True

    logger.debug("Fetch completed | pages=%s | events=%s | limit_reached=%s",
                page_number, total_events, limit_reached)

    return all_events, limit_reached

def get_event_id(event):
    identity = {
        "user_id": event.get("user_id"),
        "date_first": event.get("date_first"),
        "date_last": event.get("date_last"),
        "ip": event.get("ip"),
        "user_agent": event.get("user_agent"),
    }

    raw = json.dumps(identity, sort_keys=True, separators=(",", ":"))

    return hashlib.sha256(raw.encode("utf-8")).hexdigest()

def filter_events_by_window(events, start_time, end_time):
    start_timestamp = int(start_time.timestamp())
    end_timestamp = int(end_time.timestamp())

    candidates = []

    for event in events:
        event_timestamp = get_event_timestamp(event)

        if event_timestamp is None:
            continue

        if start_timestamp <= event_timestamp <= end_timestamp:
            candidates.append(event)

    candidates.sort(key=lambda event: (get_event_timestamp(event) or 0))

    logger.debug("Filtering completed | received=%s | candidates=%s", len(events), len(candidates))

    return candidates

def send_event_to_alloy(event):
    event_timestamp = get_event_timestamp(event)
    event_id = get_event_id(event)

    logger.debug("Sending event | event_id=%s | timestamp=%s", event_id[:12], event_timestamp)

    try:
        response = request_with_retry("POST", ALLOY_URL,
                                      headers={"Content-Type": "application/json"},
                                      json=event,
                                      timeout=REQUEST_TIMEOUT)

        if response is None:
            logger.error("Shutdown requested while sending event | event_id=%s", event_id[:12])
            return False

        logger.debug("Event sent to Alloy | event_id=%s | status=%s", event_id[:12], response.status_code)

        return True

    except Exception as exc:
        logger.error("Failed to send event | event_id=%s | error=%s", event_id[:12], exc)
        return False

def process_events(events, checkpoint):
    processed_event_ids = checkpoint.setdefault("processed_event_ids", {})
    current_timestamp = checkpoint.get("last_timestamp")

    new_events = 0
    duplicate_events = 0
    failed_events = 0

    temp_processed = dict(processed_event_ids)
    temp_timestamp = current_timestamp

    for event in events:
        if shutdown_requested:
            logger.info("Shutdown requested before processing remaining events")
            break

        event_timestamp = get_event_timestamp(event)

        if event_timestamp is None:
            continue

        event_id = get_event_id(event)

        if event_id in temp_processed:
            duplicate_events += 1
            logger.debug("Duplicate event skipped | event_id=%s | timestamp=%s",
                        event_id[:12], event_timestamp)
            continue

        logger.debug("New event detected | event_id=%s | timestamp=%s", event_id[:12], event_timestamp)

        success = send_event_to_alloy(event)

        if not success:
            failed_events += 1
            logger.warning("Event failed to send | event_id=%s", event_id[:12])
            continue

        temp_processed[event_id] = event_timestamp
        new_events += 1

        if temp_timestamp is None or event_timestamp > int(temp_timestamp):
            temp_timestamp = event_timestamp

    if temp_timestamp is not None:
        cutoff_timestamp = int(temp_timestamp) - OVERLAP_SECONDS

        temp_processed = {
            event_id: timestamp
            for event_id, timestamp in temp_processed.items()
            if int(timestamp) >= cutoff_timestamp
        }

        logger.debug("Event IDs cleaned | count=%s | cutoff=%s", len(temp_processed), cutoff_timestamp)

    checkpoint["last_timestamp"] = temp_timestamp
    checkpoint["processed_event_ids"] = temp_processed

    if new_events > 0 or failed_events > 0:
        save_checkpoint(checkpoint)

    return checkpoint, failed_events, new_events, duplicate_events

def poll_once():
    logger.info("==================================================")
    logger.info("Processing Slack access logs")
    logger.info("==================================================")

    checkpoint = load_checkpoint()

    start_time, end_time = get_poll_window(checkpoint)

    logger.debug("Poll window | start=%s | end=%s", start_time.isoformat(), end_time.isoformat())

    events, limit_reached = fetch_events_for_window(start_time, end_time)

    window_events = filter_events_by_window(events, start_time, end_time)

    checkpoint, failed_events, new_events, duplicate_events = process_events(window_events, checkpoint)

    current_checkpoint = checkpoint.get("last_timestamp")
    end_timestamp = int(end_time.timestamp())

    should_advance = (
        failed_events == 0 and
        not limit_reached and
        (current_checkpoint is None or int(current_checkpoint) < end_timestamp)
    )

    if should_advance:
        checkpoint["last_timestamp"] = end_timestamp
        save_checkpoint(checkpoint)
        if new_events > 0:
            logger.info("✓ Watermark ADVANCED | new_events=%s | watermark=%s",
                       new_events, end_timestamp)
        else:
            logger.info("✓ Watermark ADVANCED | watermark=%s (no new events)",
                       end_timestamp)

    elif failed_events > 0:
        logger.warning("✗ Watermark NOT advanced | failed=%s | successful=%s",
                      failed_events, new_events)
    elif limit_reached:
        logger.warning("✗ Watermark NOT advanced | limit_reached=True")

    if new_events > 0:
        logger.info("✓ Application summary | new=%s | duplicates=%s | failed=%s",
                    new_events, duplicate_events, failed_events)
    else:
        if duplicate_events > 0:
            logger.info("✗ Application summary (all duplicates) | duplicates=%s | failed=%s",
                        duplicate_events, failed_events)
        else:
            logger.info("✗ Application summary | no events found | failed=%s", failed_events)

    logger.info("==================================================")

def main():
    validate_configuration()

    logger.info("==================================================")
    logger.info("Slack Access Logs Collector")
    logger.info("==================================================")
    logger.info("Slack API: %s", SLACK_API_URL)
    logger.info("Polling interval: %s seconds", POLL_INTERVAL_SECONDS)
    logger.info("Overlap: %s seconds", OVERLAP_SECONDS)
    logger.info("Alloy endpoint: %s", ALLOY_URL)
    logger.info("Checkpoint: %s", CHECKPOINT_FILE)
    logger.info("==================================================")

    while not shutdown_requested:
        cycle_start = time.monotonic()

        logger.info("")
        logger.info(">>> Starting poll cycle")
        logger.info("")

        try:
            poll_once()

        except Exception as exc:
            logger.exception("Poll cycle failed: %s", exc)

        if shutdown_requested:
            break

        elapsed = time.monotonic() - cycle_start
        sleep_time = max(0, POLL_INTERVAL_SECONDS - elapsed)

        logger.info("Next poll in %s seconds", int(sleep_time))
        logger.info("")
        sleep_with_shutdown(sleep_time)

    logger.info("Slack collector stopped")

if __name__ == "__main__":
    main()
