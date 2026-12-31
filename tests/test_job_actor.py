"""A job's writes are recorded as whoever queued it. One that arrives with nobody named — a scheduler-fired cron
run, or a job queued with no context at all — is named after itself, never after the user who started the
worker process."""

from types import SimpleNamespace

from lineup import LineupProvider


def test_a_scheduled_run_is_cron_and_any_other_unnamed_job_is_job():
    assert LineupProvider._with_actor({"schedule_id": "s1"}, "hr.nightly")["arc_ctx_actor"] == "cron:hr.nightly"
    assert LineupProvider._with_actor({}, "hr.export")["arc_ctx_actor"] == "job:hr.export"
    assert LineupProvider._with_actor(None, "hr.export")["arc_ctx_actor"] == "job:hr.export"


def test_whoever_queued_it_is_kept():
    by_user = {"arc_ctx_user": "ada@x.io", "schedule_id": "s1"}
    assert "arc_ctx_actor" not in LineupProvider._with_actor(by_user, "hr.nightly")
    from_cli = {"arc_ctx_actor": "cli:vignesh@build-01"}
    assert LineupProvider._with_actor(from_cli, "hr.export")["arc_ctx_actor"] == "cli:vignesh@build-01"


def test_the_job_log_records_the_user_else_the_actor():
    assert LineupProvider._context_from({"arc_ctx_request_id": "r1", "arc_ctx_user": "ada@x.io"}) == ("r1", "ada@x.io")
    assert LineupProvider._context_from({"arc_ctx_actor": "cron:hr.nightly"}) == (None, "cron:hr.nightly")


def test_a_jobs_row_keeps_only_who_queued_it():
    labels = {"arc_ctx_user": "ada@x.io", "arc_ctx_roles": '["HR"]', "traceparent": "00-x", "schedule_id": "s1"}
    assert LineupProvider._caller_labels(labels) == {"arc_ctx_user": "ada@x.io", "arc_ctx_roles": '["HR"]'}
    assert LineupProvider._caller_labels(None) == {}


def test_a_job_run_off_its_row_has_the_caller_saved_with_it():
    saved = {"arc_ctx_user": "ada@x.io", "arc_ctx_username": "ada", "arc_ctx_roles": '["HR"]'}
    row = {"payload": {"module": "m", "context": saved}, "request_id": "r1", "triggered_by": "ada"}
    assert LineupProvider._row_labels(row) == saved


def test_a_row_without_a_saved_caller_only_has_a_name_to_record():
    row = {"payload": {"module": "m"}, "request_id": "r1", "triggered_by": "cli:vignesh@build-01"}
    assert LineupProvider._row_labels(row) == {"arc_ctx_request_id": "r1", "arc_ctx_actor": "cli:vignesh@build-01"}


def test_the_job_history_names_people_by_username():
    labels = {"arc_ctx_user": "ada@x.io", "arc_ctx_username": "ada"}
    assert LineupProvider._context_from(labels) == (None, "ada")


def test_a_worker_is_marked_as_a_service_at_boot(monkeypatch):
    import arc
    from lineup import cli

    marked = []
    relay = SimpleNamespace(run_as_service=lambda: marked.append(True))
    kernel = SimpleNamespace(has=lambda name: name == "relay", get=lambda name: relay)
    monkeypatch.setattr(arc, "boot", lambda: None)
    monkeypatch.setattr(cli, "_live_kernel", lambda: kernel)
    cli._boot()
    assert marked == [True]
