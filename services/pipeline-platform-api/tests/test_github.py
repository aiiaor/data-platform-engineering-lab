import base64

import pytest

from pipeline_platform_api.github import GitHubClient, PipelineConflict


class FakeGitHub(GitHubClient):
    def __init__(self):
        self.owner = "owner"
        self.base = "main"
        self.branch = False
        self.content = None
        self.pull = None
        self.base_file = False
        self.extra_changes = []
        self.base_sha = "abc"
        self.branch_sha = "abc"
        self.compare_status = "identical"
        self.ahead_by = 0
        self.ref_updates = []
        self.advance_branch_after_update = False

    def request(self, method, path, payload=None, **kwargs):
        if path.startswith("/contents/") and "ref=main" in path:
            return {} if self.base_file else None
        if path.startswith("/pulls?"):
            return [self.pull] if self.pull else []
        if path.startswith("/git/ref/heads/"):
            if path.endswith("main"):
                return {"object": {"sha": self.base_sha}}
            if self.branch:
                return {"object": {"sha": self.branch_sha}}
            return None
        if method == "POST" and path == "/git/refs":
            self.branch = True
            return {}
        if method == "PATCH" and path.startswith("/git/refs/heads/"):
            assert payload == {"sha": self.base_sha, "force": False}
            self.ref_updates.append(payload)
            self.branch_sha = "concurrent-commit" if self.advance_branch_after_update else self.base_sha
            return {}
        if method == "GET" and path.startswith("/compare/"):
            files = [{"filename": "data-pipelines/dags/config/pipelines/test_pipeline.yaml", "status": "added"}] if self.content else []
            return {"files": files + self.extra_changes, "status": self.compare_status, "ahead_by": self.ahead_by}
        if path.startswith("/contents/") and method == "GET":
            return {"content": base64.b64encode(self.content.encode()).decode()} if self.content else None
        if path.startswith("/contents/") and method == "PUT":
            self.content = base64.b64decode(payload["content"]).decode()
            return {}
        if method == "POST" and path == "/pulls":
            self.pull = {"number": 12, "html_url": "https://github.com/owner/repo/pull/12"}
            return self.pull
        raise AssertionError((method, path))


def test_submission_is_idempotent_and_detects_changes():
    github = FakeGitHub()
    first = github.submit("test_pipeline", "name: test\n")
    assert github.submit("test_pipeline", "name: test\n") == first
    with pytest.raises(PipelineConflict):
        github.submit("test_pipeline", "name: changed\n")


def test_rejects_pipeline_already_on_base():
    github = FakeGitHub()
    github.base_file = True
    with pytest.raises(PipelineConflict):
        github.submit("test_pipeline", "name: test\n")


def test_rejects_unrelated_changes_before_writing_or_opening_pr():
    github = FakeGitHub()
    github.branch = True
    github.extra_changes = [{"filename": "unrelated.txt", "status": "modified"}]
    with pytest.raises(PipelineConflict, match="unexpected changes"):
        github.submit("test_pipeline", "name: test\n")
    assert github.content is None
    assert github.pull is None


def test_rejects_existing_branch_with_matching_yaml_and_unrelated_changes():
    github = FakeGitHub()
    github.branch = True
    github.content = "name: test\n"
    github.extra_changes = [{"filename": "unrelated.txt", "status": "modified"}]
    with pytest.raises(PipelineConflict, match="unexpected changes"):
        github.submit("test_pipeline", github.content)
    assert github.pull is None


def test_retries_clean_stale_branch_after_base_advances():
    github = FakeGitHub()
    github.branch = True
    github.base_sha = "new-base"
    github.branch_sha = "old-base"
    github.compare_status = "behind"

    result = github.submit("test_pipeline", "name: test\n")

    assert github.ref_updates == [{"sha": "new-base", "force": False}]
    assert github.content == "name: test\n"
    assert result["pull_request_number"] == 12


def test_rejects_branch_with_its_own_commits_even_if_no_file_diff():
    github = FakeGitHub()
    github.branch = True
    github.base_sha = "new-base"
    github.branch_sha = "other-commit"
    github.compare_status = "diverged"
    github.ahead_by = 1

    with pytest.raises(PipelineConflict, match="unexpected changes"):
        github.submit("test_pipeline", "name: test\n")
    assert github.ref_updates == []
    assert github.content is None


def test_rejects_branch_changed_after_fast_forward():
    github = FakeGitHub()
    github.branch = True
    github.base_sha = "new-base"
    github.branch_sha = "old-base"
    github.compare_status = "behind"
    github.advance_branch_after_update = True

    with pytest.raises(PipelineConflict, match="changed during submission"):
        github.submit("test_pipeline", "name: test\n")
    assert github.content is None
    assert github.pull is None
