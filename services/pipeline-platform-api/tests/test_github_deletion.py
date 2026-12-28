import base64

import pytest

from pipeline_platform_api.github import GitHubClient, PipelineConflict


class FakeGitHub(GitHubClient):
    def __init__(self):
        self.owner = "owner"
        self.base = "main"
        self.content = "pipeline: orders\n"
        self.branch_sha = None
        self.files = []
        self.pull = None
        self.deleted = False

    def request(self, method, path, payload=None, **kwargs):
        if method == "GET" and path.startswith("/contents/"):
            return {"content": base64.b64encode(self.content.encode()).decode(), "sha": "blob-sha"}
        if method == "GET" and path == "/git/ref/heads/main":
            return {"object": {"sha": "base-sha"}}
        if method == "GET" and path.startswith("/git/ref/heads/"):
            return {"object": {"sha": self.branch_sha}} if self.branch_sha else None
        if method == "POST" and path == "/git/refs":
            self.branch_sha = payload["sha"]
            return {}
        if method == "GET" and path.startswith("/compare/"):
            return {"files": self.files}
        if method == "DELETE" and path.startswith("/contents/"):
            assert payload["sha"] == "blob-sha"
            self.deleted = True
            self.branch_sha = "delete-sha"
            self.files = [{"filename": "data-pipelines/dags/config/pipelines/orders.yaml", "status": "removed"}]
            return {}
        if method == "GET" and path.startswith("/pulls?"):
            return [self.pull] if self.pull else []
        if method == "POST" and path == "/pulls":
            self.pull = {"number": 3, "html_url": "https://github.com/owner/repo/pull/3"}
            return self.pull
        raise AssertionError((method, path))


def test_deletion_pr_is_idempotent():
    github = FakeGitHub()
    first = github.submit_deletion("orders", "orders.yaml", github.content)
    assert github.deleted
    assert first["status"] == "awaiting_review"
    assert github.submit_deletion("orders", "orders.yaml", github.content) == first


def test_rejects_stale_configuration_and_unexpected_branch_changes():
    github = FakeGitHub()
    with pytest.raises(PipelineConflict, match="changed"):
        github.submit_deletion("orders", "orders.yaml", "old content")
    assert not github.deleted
    github.branch_sha = "other-sha"
    github.files = [{"filename": "another-file", "status": "modified"}]
    with pytest.raises(PipelineConflict, match="unexpected"):
        github.submit_deletion("orders", "orders.yaml", github.content)
    assert not github.deleted


def test_rejects_unsafe_filename():
    with pytest.raises(PipelineConflict, match="path"):
        FakeGitHub().submit_deletion("orders", "../orders.yaml", "content")


def test_rejects_stale_empty_branch_without_modifying_it():
    github = FakeGitHub()
    github.branch_sha = "other-sha"
    with pytest.raises(PipelineConflict, match="not based"):
        github.submit_deletion("orders", "orders.yaml", github.content)
    assert not github.deleted
