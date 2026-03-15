"""
AWS Contact Center Series – TechSupport Pro
Lambda: get_estimated_wait_time

Returns ESTIMATED_WAIT_TIME, CONTACTS_IN_QUEUE, AGENTS_AVAILABLE,
and caller position in queue for a given Amazon Connect queue.

All inputs come from the Contact Flow event — no environment variables required.

Expected Contact Flow Parameters (Invoke AWS Lambda block):
    QueueId   – ARN or ID of the queue  (e.g. $.Queue.ARN)
    Channel   – VOICE | CHAT | TASK     (e.g. $.Channel)

ContactId and InstanceARN are read automatically from ContactData.

Returns:
    {
        "EstimatedWaitSeconds": 120,
        "EstimatedWaitMinutes": 2,
        "WaitMessage":          "approximately 2 minutes",
        "ContactsInQueue":      4,
        "AgentsAvailable":      2,
        "PositionInQueue":      4,
        "Status": "SUCCESS" | "NO_DATA" | "ERROR"
    }
"""

import logging
import boto3
from botocore.exceptions import ClientError

logger = logging.getLogger()
logger.setLevel(logging.INFO)

connect = boto3.client("connect")


# ── helpers ───────────────────────────────────────────────────────────────────

def _parse_id_from_arn(arn_or_id: str) -> str:
    """
    Return just the resource ID whether the input is a full ARN or a plain ID.
    e.g. arn:aws:connect:us-east-1:123456789:instance/abc/queue/xyz  ->  xyz
         xyz  ->  xyz
    """
    return arn_or_id.split("/")[-1] if "/" in arn_or_id else arn_or_id


def _seconds_to_message(seconds: int) -> str:
    """Convert raw seconds into a caller-friendly phrase."""
    if seconds < 60:
        return "less than 1 minute"
    minutes = round(seconds / 60)
    return f"approximately {minutes} minute{'s' if minutes != 1 else ''}"


def _extract_metric(results: list, metric_name: str, queue_id: str) -> float | None:
    """
    Pull a named metric value from GetCurrentMetricData MetricResults,
    matching on both metric name AND the queue dimension so we never
    accidentally return a value from a different queue in the result set.

    Response shape per boto3 docs:
      MetricResults[].Dimensions.Queue.Id  — plain queue ID (not ARN)
      MetricResults[].Collections[].Metric.Name
      MetricResults[].Collections[].Value
    """
    for result in results:
        dim_queue_id = result.get("Dimensions", {}).get("Queue", {}).get("Id", "")
        if dim_queue_id and dim_queue_id != queue_id:
            continue
        for collection in result.get("Collections", []):
            if collection.get("Metric", {}).get("Name") == metric_name:
                return collection.get("Value")
    return None


# ── core metric fetch ─────────────────────────────────────────────────────────

def _get_queue_metrics(instance_id: str, queue_id: str, channel: str) -> list:
    """
    Fetch ESTIMATED_WAIT_TIME, CONTACTS_IN_QUEUE, and AGENTS_AVAILABLE
    via GetCurrentMetricData for a single queue + channel.

    Groupings order matters: CHANNEL must be first per API docs.
    Filters accept both ARN and plain ID — pass raw_queue_id directly.
    """
    response = connect.get_current_metric_data(
        InstanceId=instance_id,
        Filters={
            "Queues":   [queue_id],
            "Channels": [channel],
        },
        Groupings=["CHANNEL", "QUEUE"],
        CurrentMetrics=[
            {"Name": "ESTIMATED_WAIT_TIME", "Unit": "SECONDS"},
            {"Name": "CONTACTS_IN_QUEUE",   "Unit": "COUNT"},
            {"Name": "AGENTS_AVAILABLE",    "Unit": "COUNT"},
        ],
    )
    return response.get("MetricResults", [])


# ── handler ───────────────────────────────────────────────────────────────────

def lambda_handler(event: dict, context) -> dict:
    logger.info("Event received: %s", event)

    contact_data = event.get("Details", {}).get("ContactData", {})
    params       = event.get("Details", {}).get("Parameters", {})

    contact_id  = contact_data.get("ContactId")
    instance_id = _parse_id_from_arn(contact_data.get("InstanceARN", ""))

    # QueueId may arrive as a full ARN from $.Queue.ARN — normalise to plain ID
    raw_queue_id = params.get("QueueId", "")
    queue_id     = _parse_id_from_arn(raw_queue_id)
    channel      = params.get("Channel", "VOICE").upper()

    # ── validate ──────────────────────────────────────────────────────────────
    missing = [k for k, v in {
        "QueueId":    queue_id,
        "ContactId":  contact_id,
        "InstanceId": instance_id,
    }.items() if not v]

    if missing:
        logger.error("Missing required fields: %s", missing)
        return {"Status": "ERROR", "ErrorMessage": f"Missing fields: {', '.join(missing)}"}

    logger.info(
        "InstanceId=%s | QueueId=%s | Channel=%s | ContactId=%s",
        instance_id, queue_id, channel, contact_id,
    )

    # ── real-time metrics ─────────────────────────────────────────────────────
    try:
        results = _get_queue_metrics(instance_id, raw_queue_id, channel)
    except ClientError as e:
        code = e.response["Error"]["Code"]
        msg  = e.response["Error"]["Message"]
        logger.error("GetCurrentMetricData error [%s]: %s", code, msg)
        return {"Status": "ERROR", "ErrorMessage": f"{code}: {msg}"}

    if not results:
        logger.warning("No metric data returned for queue %s", queue_id)
        return {
            "Status":               "NO_DATA",
            "EstimatedWaitSeconds": 0,
            "EstimatedWaitMinutes": 0,
            "WaitMessage":          "unknown wait time",
            "ContactsInQueue":      0,
            "AgentsAvailable":      0,
            "PositionInQueue":      0,
        }

    wait_seconds = _extract_metric(results, "ESTIMATED_WAIT_TIME", queue_id)
    contacts     = _extract_metric(results, "CONTACTS_IN_QUEUE",   queue_id)
    agents       = _extract_metric(results, "AGENTS_AVAILABLE",    queue_id)

    if wait_seconds is None:
        logger.warning("ESTIMATED_WAIT_TIME is null — insufficient queue history.")
        wait_seconds = 0
        status = "NO_DATA"
    else:
        wait_seconds = int(wait_seconds)
        status = "SUCCESS"

    # PositionInQueue = CONTACTS_IN_QUEUE — callers already waiting ahead of this contact
    position = int(contacts or 0)

    result = {
        "Status":               status,
        "EstimatedWaitSeconds": wait_seconds,
        "EstimatedWaitMinutes": max(1, round(wait_seconds / 60)) if wait_seconds > 0 else 0,
        "WaitMessage":          _seconds_to_message(wait_seconds),
        "ContactsInQueue":      int(contacts or 0),
        "AgentsAvailable":      int(agents   or 0),
        "PositionInQueue":      position,
    }

    logger.info("Result: %s", result)
    return result
