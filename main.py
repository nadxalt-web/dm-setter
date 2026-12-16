import hashlib
import hmac
import json
import os
from datetime import datetime, timezone

import httpx
from dotenv import load_dotenv
from fastapi import FastAPI, Request
from fastapi.responses import PlainTextResponse, Response
from supabase import create_client

load_dotenv()

VERIFY_TOKEN = os.getenv("VERIFY_TOKEN", "")
APP_SECRET = os.getenv("APP_SECRET", "")
IG_USER_ID = os.getenv("IG_USER_ID", "")
IG_ACCESS_TOKEN = os.getenv("IG_ACCESS_TOKEN", "")
GRAPH_BASE = os.getenv("GRAPH_BASE", "https://graph.facebook.com")
GRAPH_VERSION = os.getenv("GRAPH_VERSION", "v27.0")
SUPABASE_URL = os.getenv("SUPABASE_URL", "")
SUPABASE_SERVICE_KEY = os.getenv("SUPABASE_SERVICE_KEY", "")
HARDCODED_REPLY = os.getenv(
    "HARDCODED_REPLY",
    "Hey! Thanks for your DM. Someone will reply here shortly.",
)

app = FastAPI()
supabase = create_client(SUPABASE_URL, SUPABASE_SERVICE_KEY) if SUPABASE_URL else None


def valid_signature(raw_body: bytes, header: str | None) -> bool:
    if not APP_SECRET or not header or not header.startswith("sha256="):
        return False
    expected = hmac.new(APP_SECRET.encode(), raw_body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, header.split("=", 1)[1])


async def send_message(recipient_igsid: str, text: str) -> str | None:
    """Send a text reply through the Instagram Messaging API."""
    url = f"{GRAPH_BASE}/{GRAPH_VERSION}/{IG_USER_ID}/messages"
    headers = {"Authorization": f"Bearer {IG_ACCESS_TOKEN}"}
    payload = {"recipient": {"id": recipient_igsid}, "message": {"text": text}}
    try:
        async with httpx.AsyncClient(timeout=15) as client:
            resp = await client.post(url, headers=headers, json=payload)
        if resp.status_code >= 400:
            print("SEND FAILED:", resp.status_code, resp.text)
            return None
        return resp.json().get("message_id")
    except Exception as exc:
        print("SEND ERROR:", exc)
        return None


def get_or_create_conversation(ig_account_id: str, prospect_igsid: str) -> str:
    found = (
        supabase.table("conversations")
        .select("id")
        .eq("ig_account_id", ig_account_id)
        .eq("prospect_igsid", prospect_igsid)
        .limit(1)
        .execute()
    )
    if found.data:
        return found.data[0]["id"]

    created = (
        supabase.table("conversations")
        .insert({"ig_account_id": ig_account_id, "prospect_igsid": prospect_igsid})
        .execute()
    )
    return created.data[0]["id"]


def store_event(event_id: str, payload: dict) -> bool:
    """Insert the event. Return False if it was already processed."""
    try:
        supabase.table("webhook_events").insert(
            {"event_id": event_id, "payload": payload}
        ).execute()
        return True
    except Exception as exc:
        text = str(exc).lower()
        if "duplicate" in text or "23505" in text:
            return False
        raise


@app.get("/webhooks/instagram")
async def verify(request: Request):
    params = request.query_params
    if params.get("hub.verify_token") == VERIFY_TOKEN:
        return PlainTextResponse(params.get("hub.challenge", ""))
    return Response(status_code=403)


@app.post("/webhooks/instagram")
async def receive(request: Request):
    raw = await request.body()
    if not valid_signature(raw, request.headers.get("X-Hub-Signature-256")):
        return Response(status_code=401)

    try:
        data = json.loads(raw)
    except json.JSONDecodeError:
        return Response(status_code=400)

    for entry in data.get("entry", []):
        ig_account_id = str(entry.get("id", ""))
        for event in entry.get("messaging", []):
            message = event.get("message") or {}
            if not message:
                continue
            if message.get("is_echo"):
                continue

            mid = message.get("mid")
            text = message.get("text")
            sender_id = str((event.get("sender") or {}).get("id", ""))
            if not mid or not text or not sender_id:
                continue

            try:
                if not store_event(mid, event):
                    continue  # duplicate, skip

                conversation_id = get_or_create_conversation(ig_account_id, sender_id)

                ts_ms = event.get("timestamp")
                sent_at = (
                    datetime.fromtimestamp(int(ts_ms) / 1000, tz=timezone.utc).isoformat()
                    if ts_ms
                    else None
                )

                supabase.table("messages").insert(
                    {
                        "conversation_id": conversation_id,
                        "ig_message_id": mid,
                        "direction": "inbound",
                        "body": text,
                        "sent_at": sent_at,
                    }
                ).execute()

                reply_id = await send_message(sender_id, HARDCODED_REPLY)

                if reply_id:
                    supabase.table("messages").insert(
                        {
                            "conversation_id": conversation_id,
                            "ig_message_id": reply_id,
                            "direction": "outbound",
                            "sender_type": "ai",
                            "body": HARDCODED_REPLY,
                        }
                    ).execute()
            except Exception as exc:
                print("PROCESSING ERROR:", exc)
                return Response(status_code=500)

    return Response(status_code=200)
