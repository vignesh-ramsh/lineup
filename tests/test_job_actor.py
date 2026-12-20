"""A job's writes are recorded as whoever queued it. One that arrives with nobody named — a scheduler-fired cron
run, or a job queued with no context at all — is named after itself, never after the user who started the
worker process."""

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
