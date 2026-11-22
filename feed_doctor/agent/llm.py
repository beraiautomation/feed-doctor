"""The LLM triage agent: a tool-calling loop over any OpenAI-compatible chat API.

Works with OpenRouter (free models), Ollama on your own computer, or any compatible server:

    FEED_DOCTOR_LLM_BASE_URL   default https://openrouter.ai/api/v1   (Ollama: http://localhost:11434/v1)
    FEED_DOCTOR_LLM_API_KEY    your key (Ollama ignores it)

Limits that stop runaway cost: a step budget, a token budget, and a per-call timeout. When a
budget runs out, the agent must answer with what it has. It never gets write access: its
answer is a proposal that a person applies with `apply-fix`.
"""

from __future__ import annotations

import json
import os
import re
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

from .. import config as cfgmod
from ..contracts import PARTNERS
from ..evaluate import ACTIONS, AgentReport
from ..incidents import CAUSES
from ..paths import Paths
from .tools import Tools, openai_tools

CAUSE_HELP = {
    "schema_drift": "the partner changed column names or layout",
    "duplicate_rows": "the partner sent the exact same rows more than once",
    "key_collision": "different rows share an id (not exact copies), so dropping duplicates would lose data",
    "late_file": "the file has not arrived yet",
    "bad_codes": "lab codes are local codes instead of LOINC",
    "tz_shift": "times are local time but marked as UTC",
    "null_ids": "records are missing the patient reference",
    "type_change": "a column's value format changed (e.g. units inside a number)",
    "truncated_file": "the file was cut off, rows are missing",
    "pipeline_config": "the partner file is fine; our own pipeline settings broke it",
}

SYSTEM = f"""You are an on-call data engineer diagnosing failed loads in a healthcare data pipeline.
Partner files land daily, go through data-quality checks, then load into tables. A failed batch
means a check stopped the load. Your job: find the root cause of every failed batch and propose a fix
for a person to review. You can only read; you cannot change anything.

Work like this:
1. Call list_failures.
2. For each failed batch, look at evidence: read_events, then peek_file and compare_with_previous.
3. If the file looks the same as the last good day, suspect our own settings: call read_config and
   check whether it changed after the last good load. Read pipeline code if you need to.
4. Don't guess from the check name alone. Several causes fail the same check.

Causes (pick exactly one per failed batch):
{json.dumps(CAUSE_HELP, indent=1)}

Fix actions:
- "config_change": give a config_patch. It is merged into the config; a null value removes a setting.
  Only these settings exist: {json.dumps(cfgmod.PARTNER_KEYS)}
  Thresholds (avoid loosening them to hide a problem): {json.dumps(cfgmod.DEFAULT_THRESHOLDS)}
- "wait_and_rerun": nothing is wrong with our side; the file needs to arrive.
- "request_resend": the data can't be repaired safely on our side; the partner must send it again.

A fix must make the batch load with correct data. A fix that loads wrong data is the worst outcome.

When done, reply with ONLY a JSON object, no other text:
{{"diagnoses": [{{"partner": "...", "day": "YYYY-MM-DD", "cause": "...",
  "evidence": ["short facts you saw"], "confidence": 0.0-1.0,
  "fix": {{"action": "config_change|wait_and_rerun|request_resend",
          "config_patch": {{"partners": {{"<partner>": {{...}}}}}}}}}}]}}
Leave out config_patch unless the action is config_change. Patient fields are masked; that is expected."""


class ChatClient(Protocol):
    def chat(self, messages: list[dict], tools: list[dict]) -> dict: ...


@dataclass
class OpenAICompatible:
    model: str
    base_url: str = ""
    api_key: str = ""
    timeout: float = 120.0
    max_retries: int = 3

    def __post_init__(self):
        self.base_url = (self.base_url or os.environ.get("FEED_DOCTOR_LLM_BASE_URL")
                         or "https://openrouter.ai/api/v1").rstrip("/")
        self.api_key = self.api_key or os.environ.get("FEED_DOCTOR_LLM_API_KEY", "")

    def chat(self, messages: list[dict], tools: list[dict]) -> dict:
        req_body = {"model": self.model, "messages": messages, "temperature": 0}
        if tools:
            req_body["tools"] = tools
        body = json.dumps(req_body).encode()
        headers = {"Content-Type": "application/json", "X-Title": "feed-doctor"}
        if self.api_key:
            headers["Authorization"] = f"Bearer {self.api_key}"
        for attempt in range(1, self.max_retries + 1):
            req = urllib.request.Request(f"{self.base_url}/chat/completions", data=body, headers=headers)
            try:
                with urllib.request.urlopen(req, timeout=self.timeout) as r:
                    data = json.loads(r.read())
                if "error" in data:
                    raise RuntimeError(f"model error: {data['error']}")
                if not data.get("choices") or "message" not in data["choices"][0]:
                    raise RuntimeError(f"unexpected reply from the model server: {str(data)[:200]}")
                return data
            except urllib.error.HTTPError as e:
                if e.code in (429, 500, 502, 503) and attempt < self.max_retries:
                    time.sleep(2 ** attempt)  # rate limits are common on free models
                    continue
                raise RuntimeError(f"HTTP {e.code}: {e.read()[:300]!r}") from e
            except urllib.error.URLError as e:
                raise RuntimeError(f"can't reach {self.base_url}: {e.reason}") from e
            except (TimeoutError, json.JSONDecodeError) as e:
                if attempt < self.max_retries:
                    continue
                raise RuntimeError(f"bad or slow reply from {self.base_url}: {e}") from e
        raise RuntimeError("unreachable")


def parse_answer(text: str) -> list[dict]:
    """Pull the JSON answer out of the model's reply and check its shape."""
    s = text.strip()
    if s.startswith("```"):
        s = s.strip("`")
        s = s[s.find("{"):]
    start, end = s.find("{"), s.rfind("}")
    if start < 0 or end < 0:
        raise ValueError("no JSON object in the answer")
    obj = json.loads(s[start:end + 1])
    diags = obj.get("diagnoses") if isinstance(obj, dict) else None
    if not isinstance(diags, list):
        raise TypeError("answer needs a 'diagnoses' list")
    for d in diags:
        if not isinstance(d, dict):
            raise TypeError("each diagnosis must be an object")
        if d.get("partner") not in PARTNERS:
            raise ValueError(f"partner {d.get('partner')!r} is not one of {list(PARTNERS)}")
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", str(d.get("day"))):
            raise ValueError("day must look like 2026-11-06")
        if d.get("cause") not in CAUSES:
            raise ValueError(f"cause {d.get('cause')!r} is not one of {CAUSES}")
        fix = d.get("fix")
        if not isinstance(fix, dict) or fix.get("action") not in ACTIONS:
            raise ValueError(f"fix.action must be one of {list(ACTIONS)}")
        patch = fix.get("config_patch")
        if patch and fix["action"] != "config_change":
            raise ValueError("config_patch only goes with action config_change")
        if fix["action"] == "config_change":
            if not patch:
                raise ValueError("config_change needs a config_patch")
            cfgmod.validate(cfgmod.normalize(cfgmod.merge(cfgmod.defaults(), _shape_ok(patch))))
    return diags


def _shape_ok(patch: object) -> dict:
    cfgmod._check_patch_shape(patch)
    return patch  # type: ignore[return-value]


def llm_agent(client: ChatClient, max_steps: int = 16, max_tokens: int = 120_000,
              memory: Path | None = None):
    def run(paths: Paths) -> AgentReport:
        tools = Tools(paths, memory)
        specs = openai_tools()
        msgs: list[dict] = [{"role": "system", "content": SYSTEM},
                            {"role": "user", "content": "Some batches failed in the last run. Diagnose them."}]
        rep = AgentReport([])
        t0 = time.time()
        answer_tries = 0
        for step in range(1, max_steps + 1):
            out_of_budget = rep.tokens_in + rep.tokens_out >= max_tokens or step == max_steps
            if out_of_budget:
                msgs.append({"role": "user", "content": "Budget is used up. Answer now with the JSON only."})
            data = client.chat(msgs, [] if out_of_budget else specs)
            usage = data.get("usage") or {}
            rep.tokens_in += int(usage.get("prompt_tokens") or 0)
            rep.tokens_out += int(usage.get("completion_tokens") or 0)
            msg = data["choices"][0]["message"]
            calls = msg.get("tool_calls") or []
            msgs.append({k: v for k, v in msg.items() if k in ("role", "content", "tool_calls") and v is not None}
                        | {"role": "assistant"})
            rep.steps = step
            if calls and not out_of_budget:
                for c in calls:
                    name = c["function"]["name"]
                    try:
                        args = json.loads(c["function"].get("arguments") or "{}")
                        fn = getattr(tools, name) if name in {s["function"]["name"] for s in specs} else None
                        result = fn(**args) if fn else f"unknown tool {name}"
                    except Exception as e:  # noqa: BLE001  bad arguments go back to the model, not up the stack
                        result = f"error: {type(e).__name__}: {e}"
                    rep.transcript.append({"step": step, "tool": name, "args": c["function"].get("arguments"),
                                           "result": result[:400]})
                    msgs.append({"role": "tool", "tool_call_id": c.get("id", name), "content": result})
                continue
            try:
                rep.diagnoses = parse_answer(msg.get("content") or "")
                break
            except (ValueError, TypeError, json.JSONDecodeError, cfgmod.ConfigError) as e:
                answer_tries += 1
                rep.transcript.append({"step": step, "bad_answer": str(e)})
                if answer_tries >= 2 or out_of_budget:
                    rep.error = f"no valid answer: {e}"
                    break
                msgs.append({"role": "user", "content": f"That answer was not valid: {e}. Reply with the JSON only."})
        rep.seconds = time.time() - t0
        return rep

    return run
