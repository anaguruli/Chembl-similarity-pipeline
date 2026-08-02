import src.notifications as notifications


class _FakeTaskInstance:
    def __init__(self, task_id: str, try_number: int):
        self.task_id = task_id
        self.try_number = try_number


class _FakeDag:
    def __init__(self, dag_id: str):
        self.dag_id = dag_id


class _FakeResponse:
    def raise_for_status(self):
        return None


def _context(dag_id: str, try_number: int = 1, task_id: str = "some_task"):
    return {
        "task_instance": _FakeTaskInstance(task_id, try_number),
        "dag": _FakeDag(dag_id),
        "run_id": "manual__2026-08-02",
    }


def test_notify_failure_is_skipped_without_a_webhook_url(monkeypatch):
    monkeypatch.delenv("FAILURE_WEBHOOK_URL", raising=False)
    calls = []
    monkeypatch.setattr(
        notifications.requests, "post", lambda *a, **k: calls.append((a, k))
    )

    notifications.notify_failure(_context("chembl_molecule_similarity"))

    assert calls == []


def test_notify_failure_posts_an_adaptive_card_with_run_details(monkeypatch):
    monkeypatch.setenv("FAILURE_WEBHOOK_URL", "https://example.com/webhook")
    captured = {}

    def fake_post(url, json, timeout):
        captured["url"] = url
        captured["json"] = json
        captured["timeout"] = timeout
        return _FakeResponse()

    monkeypatch.setattr(notifications.requests, "post", fake_post)

    notifications.notify_failure(
        _context("chembl_molecule_similarity", try_number=2, task_id="fingerprint_compounds")
    )

    assert captured["url"] == "https://example.com/webhook"
    card_body = captured["json"]["attachments"][0]["content"]["body"]
    facts = {fact["title"]: fact["value"] for fact in card_body[2]["facts"]}
    assert facts["DAG"] == "chembl_molecule_similarity"
    assert facts["Task"] == "fingerprint_compounds"
    assert facts["Attempt"] == "2"
    # Any DAG other than the notification demo always uses the default stage.
    assert card_body[3]["text"] == notifications.DEFAULT_STAGE["title"]


def test_notify_failure_escalates_stage_by_attempt_for_the_demo_dag(monkeypatch):
    monkeypatch.setenv("FAILURE_WEBHOOK_URL", "https://example.com/webhook")
    captured = {}

    def fake_post(url, json, timeout):
        captured["json"] = json
        return _FakeResponse()

    monkeypatch.setattr(notifications.requests, "post", fake_post)

    notifications.notify_failure(
        _context(notifications.DEMO_DAG_ID, try_number=3, task_id="fail")
    )

    card_body = captured["json"]["attachments"][0]["content"]["body"]
    expected_stage = notifications.DEMO_STAGES[3]
    assert card_body[1]["url"].endswith(expected_stage["image"])
    assert card_body[3]["text"] == expected_stage["title"]


def test_notify_failure_falls_back_to_default_stage_beyond_known_attempts(monkeypatch):
    monkeypatch.setenv("FAILURE_WEBHOOK_URL", "https://example.com/webhook")
    captured = {}

    def fake_post(url, json, timeout):
        captured["json"] = json
        return _FakeResponse()

    monkeypatch.setattr(notifications.requests, "post", fake_post)

    notifications.notify_failure(
        _context(notifications.DEMO_DAG_ID, try_number=99, task_id="fail")
    )

    card_body = captured["json"]["attachments"][0]["content"]["body"]
    assert card_body[3]["text"] == notifications.DEFAULT_STAGE["title"]
