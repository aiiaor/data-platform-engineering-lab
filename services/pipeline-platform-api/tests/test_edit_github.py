import base64
import pytest
from pipeline_platform_api.github import GitHubClient, PipelineConflict

YAML = 'data-pipelines/dags/config/pipelines/orders.yaml'
SQL = 'data-pipelines/dbt/order_analytics/models/platform/sales.sql'

class FakeGitHub(GitHubClient):
    def __init__(self):
        self.owner = 'owner'; self.base = 'main'; self.base_files = {YAML: 'old yaml', SQL: 'old sql'}
        self.head = None; self.branch_files = {}; self.pending = {}; self.pr = None; self.unrelated = False
    def request(self, method, path, payload=None, **kwargs):
        if path == '/git/ref/heads/main': return {'object': {'sha': 'base'}}
        if method == 'GET' and path.startswith('/git/ref/heads/'): return {'object': {'sha': self.head}} if self.head else None
        if method == 'GET' and path.startswith('/contents/'):
            filename, ref = path.split('/contents/', 1)[1].split('?ref=')
            data = self.base_files if ref == 'base' else self.branch_files
            if filename not in data: return None
            return {'content': base64.b64encode(data[filename].encode()).decode()}
        if method == 'POST' and path == '/git/refs': self.head = payload['sha']; return {}
        if method == 'GET' and path.startswith('/compare/'):
            files = [{'filename': p, 'status': 'modified'} for p in self.branch_files]
            if self.unrelated: files.append({'filename': 'other.txt', 'status': 'modified'})
            return {'files': files, 'status': 'identical', 'ahead_by': 0}
        if method == 'GET' and path.startswith('/git/commits/'): return {'tree': {'sha': 'base-tree'}}
        if method == 'POST' and path == '/git/trees': self.pending = {x['path']: x['content'] for x in payload['tree']}; return {'sha': 'tree'}
        if method == 'POST' and path == '/git/commits': return {'sha': 'new-head'}
        if method == 'PATCH' and path.startswith('/git/refs/heads/'):
            assert payload['force'] is False
            self.head = payload['sha']; self.branch_files = self.pending.copy(); return {}
        if method == 'GET' and path.startswith('/pulls?'): return [self.pr] if self.pr else []
        if method == 'POST' and path == '/pulls': self.pr = {'number': 17, 'html_url': 'https://github.com/a/b/pull/17'}; return self.pr
        raise AssertionError((method, path))


def test_atomic_edit_includes_changed_files_only_and_retries():
    gh = FakeGitHub()
    files = {YAML: ('old yaml', 'new yaml'), SQL: ('old sql', 'new sql')}
    first = gh.submit_edit('orders', files)
    assert gh.branch_files == {YAML: 'new yaml', SQL: 'new sql'}
    assert gh.submit_edit('orders', files) == first
    with pytest.raises(PipelineConflict, match='different'):
        gh.submit_edit('orders', {YAML: ('old yaml', 'other yaml'), SQL: ('old sql', 'new sql')})


def test_rejects_stale_github_file_before_branch_creation():
    gh = FakeGitHub()
    with pytest.raises(PipelineConflict, match='changed'):
        gh.submit_edit('orders', {YAML: ('stale yaml', 'new yaml')})
    assert gh.head is None


def test_rejects_unrelated_changes_on_existing_branch():
    gh = FakeGitHub(); gh.head = 'other'; gh.unrelated = True
    with pytest.raises(PipelineConflict, match='unexpected'):
        gh.submit_edit('orders', {YAML: ('old yaml', 'new yaml')})
    assert gh.pr is None


def test_only_changed_model_is_committed():
    gh = FakeGitHub()
    gh.submit_edit('orders', {YAML: ('old yaml', 'old yaml'), SQL: ('old sql', 'new sql')})
    assert gh.branch_files == {SQL: 'new sql'}
