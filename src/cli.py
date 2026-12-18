"""Work with a running local Fieldnotes API from a terminal or shell script."""

import argparse
import json
import os
import sys
import time
import uuid

import httpx

from .api_client import HarnessClient
from .models import REJECTED_STATE, TERMINAL_STATES

CLOSED = {*TERMINAL_STATES, REJECTED_STATE}


def parser() -> argparse.ArgumentParser:
    root = argparse.ArgumentParser(description=__doc__)
    root.add_argument("--json", action="store_true", help="print structured output")
    root.add_argument("--port", type=int, default=os.getenv("HARNESS_API_PORT", "8000"))
    commands = root.add_subparsers(dest="action", required=True)
    commands.add_parser("list", help="list jobs, newest first")
    commands.add_parser("load", help="show scheduler counts and limits")
    submit = commands.add_parser("submit", help="start a review and print its ID")
    submit.add_argument("question")
    submit.add_argument("--tenant", default="alice")
    submit.add_argument(
        "--class", dest="job_class", choices=["short", "long"], default="short"
    )
    submit.add_argument("--deadline", type=int, default=600, metavar="SECONDS")
    submit.add_argument("--key", help="reuse the same key and question on retry")

    for action, summary in (
        ("status", "inspect progress and the current approval ID"),
        ("report", "print the draft or publication as Markdown"),
        ("activity", "inspect attempts and event deliveries"),
        ("approve", "publish the draft identified by the approval ID"),
        ("reject", "decline the draft identified by the approval ID"),
        ("cancel", "request cancellation"),
    ):
        sub = commands.add_parser(action, help=summary)
        sub.add_argument("job_id")
        if action == "status":
            sub.add_argument(
                "--wait",
                type=int,
                default=0,
                metavar="SECONDS",
                help="poll until a decision is needed or the job closes",
            )
        if action in ("approve", "reject"):
            sub.add_argument("approval_id", help="copy this ID from status")
        if action in ("approve", "reject", "cancel"):
            sub.add_argument("--event-id", help="reuse this ID on retry")
    return root


def checked(reply: dict) -> dict:
    body = reply["body"]
    if reply["status"] >= 400:
        reason = body.get("detail") or body.get("error") or body.get("outcome")
        if isinstance(reason, list):
            reason = ". ".join(item["msg"] for item in reason)
        raise ValueError(f"HTTP {reply['status']} · {reason or 'Request failed'}")
    return body


def status(client, job_id, wait):
    end = time.monotonic() + wait
    while True:
        job = checked(client.get_job(job_id))
        if not wait or job["state"] in CLOSED or job.get("awaiting_approval"):
            return job
        if time.monotonic() >= end:
            raise TimeoutError(f"{job_id} is still {job['state']}. Check status again.")
        time.sleep(0.5)


def execute(client: HarnessClient, args) -> dict | list:
    action = args.action
    if action == "list":
        return client.list_jobs()[::-1]
    if action == "load":
        return client.load()
    if action == "submit":
        if not args.question.strip():
            raise ValueError("Provide a research question.")
        args.key = args.key or uuid.uuid4().hex
        result = checked(
            client.create_job(
                args.tenant, args.key, args.question, args.job_class, args.deadline
            )
        )
        if result.get("state") == REJECTED_STATE:
            raise ValueError("This key was rejected at admission. Use a fresh key.")
        return result

    job_id = args.job_id
    if action == "status":
        return status(client, job_id, args.wait)
    if action == "report":
        return {"job_id": job_id, "markdown": client.read_report(job_id)}
    if action == "activity":
        return client.activity(job_id)

    args.event_id = args.event_id or uuid.uuid4().hex
    if action == "cancel":
        reply = client.send_event(job_id, args.event_id, "cancel")
    else:
        reply = client.approve(job_id, args.approval_id, action, args.event_id)
    event = checked(reply)
    if event["outcome"].startswith("ignored") or event["outcome"] == "late_approval":
        raise ValueError(
            f"Decision was not applied ({event['outcome']}). Check status."
        )
    return event


def display(args, result):
    if args.json or args.action in ("activity", "load"):
        print(json.dumps(result, indent=2, ensure_ascii=False))
    elif args.action == "list":
        for row in result:
            topic = " ".join(row["request"].split())[:72]
            print(row["job_id"], row["status"], row["tenant_id"], topic, sep="  ")
    elif args.action == "submit":
        print(result["job_id"])
    elif args.action == "report":
        sys.stdout.write(result["markdown"])
    elif args.action == "status":
        print(result["job_id"], result["state"], result.get("phase", ""))
        if result.get("status_source") == "snapshot":
            print("Last saved view. The worker is unavailable.")
        if result.get("awaiting_approval"):
            print("Approval ID", result["pending_approval_id"])
        if result.get("error"):
            print(result["error"])
    else:
        print(result["outcome"], result["event_id"])


def main(argv=None) -> int:
    options = parser()
    args = options.parse_args(argv)
    if not 1 <= args.port <= 65535:
        options.error("Use a port between 1 and 65535")
    if getattr(args, "wait", 0) < 0:
        options.error("Wait time cannot be negative")
    client = HarnessClient(f"http://127.0.0.1:{args.port}")
    try:
        display(args, execute(client, args))
        return 0
    except (httpx.HTTPError, TimeoutError, ValueError) as exc:
        error = str(exc)
        if isinstance(exc, httpx.HTTPStatusError):
            response = exc.response
            try:
                reason = response.json().get("detail", response.reason_phrase)
            except (ValueError, AttributeError):
                reason = response.reason_phrase
            error = f"HTTP {response.status_code} · {reason}"
        if isinstance(exc, httpx.ConnectError):
            error = f"Cannot connect on port {args.port}. Start the API with make dev."
        print(error, file=sys.stderr)
        if isinstance(exc, httpx.TransportError) or error.startswith("HTTP 503"):
            for name in ("key", "event_id"):
                value = getattr(args, name, None)
                if value:
                    print(
                        f"Retry with --{name.replace('_', '-')} {value}",
                        file=sys.stderr,
                    )
        return 1
    finally:
        client.close()


if __name__ == "__main__":
    raise SystemExit(main())
