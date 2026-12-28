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

    def request(self, method, path, payload=None, **kwargs):
        if path.startswith("/contents/") and "ref=main" in path:
            return {} if self.base_file else None
        if path.startswith("/pulls?"):
            return [self.pull] if self.pull else []
        if path.startswith("/git/ref/heads/"):
            if path.endswith("main") or self.branch:
                return {"object": {"sha": "abc"}}
            return None
        if method == "POST" and path == "/git/refs":
            self.branch = True
            return {}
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
