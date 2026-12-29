import base64
import pytest
from pipeline_platform_api.github import GitHubClient, PipelineConflict

class GitHubFake(GitHubClient):
    def __init__(self):
        self.owner = 'owner'; self.base = 'main'; self.head = None; self.files = {}; self.pending = {}; self.pr = None; self.base_paths = []
    def request(self, method, path, payload=None, **kwargs):
        if path.startswith('/git/ref/heads/'):
            return {'object': {'sha': 'base'}} if path.endswith('main') else ({'object': {'sha': self.head}} if self.head else None)
        if path.startswith('/git/commits/') and method == 'GET': return {'tree': {'sha': 'base-tree'}}
        if path.startswith('/git/trees/') and method == 'GET': return {'tree': [{'type': 'blob', 'path': p} for p in self.base_paths], 'truncated': False}
        if path.startswith('/contents/') and method == 'GET':
            if '?ref=base' in path: return None
            filename = path.split('/contents/', 1)[1].split('?')[0]
            return {'content': base64.b64encode(self.files[filename].encode()).decode()}
        if path == '/git/refs' and method == 'POST': self.head = payload['sha']; return {}
        if path.startswith('/compare/'):
            return {'files': [{'filename': p, 'status': 'added'} for p in self.files], 'status': 'identical', 'ahead_by': 0}
        if path == '/git/trees' and method == 'POST': self.pending = {x['path']: x['content'] for x in payload['tree']}; return {'sha': 'tree'}
        if path == '/git/commits' and method == 'POST': return {'sha': 'commit'}
        if path.startswith('/git/refs/heads/') and method == 'PATCH':
            assert payload['force'] is False
            self.head = payload['sha']
            if self.head == 'commit': self.files = self.pending.copy()
            return {}
        if path.startswith('/pulls?'): return [self.pr] if self.pr else []
        if path == '/pulls' and method == 'POST': self.pr = {'number': 1, 'html_url': 'https://github.com/a/b/pull/1'}; return self.pr
        raise AssertionError((method, path))

def test_two_files_are_committed_together_and_retry_is_idempotent():
    gh = GitHubFake()
    result = gh.submit_transformation('pipeline', 'pipeline yaml', 'sales', 'select 1')
    assert len(gh.files) == 2
    assert result == gh.submit_transformation('pipeline', 'pipeline yaml', 'sales', 'select 1')
    with pytest.raises(PipelineConflict): gh.submit_transformation('pipeline', 'changed', 'sales', 'select 1')

def test_existing_model_anywhere_in_project_rejected():
    gh = GitHubFake(); gh.base_paths = ['data-pipelines/dbt/order_analytics/models/other/sales.sql']
    with pytest.raises(PipelineConflict, match='model'): gh.submit_transformation('pipeline', 'yaml', 'sales', 'select 1')
    assert gh.head is None

class DeleteFake(GitHubFake):
    def __init__(self):
        super().__init__()
        self.base_files = {
            'data-pipelines/dags/config/pipelines/pipeline.yaml': 'pipeline yaml',
            'data-pipelines/dbt/order_analytics/models/platform/sales.sql': 'select 1',
        }
        self.removed = []
    def request(self, method, path, payload=None, **kwargs):
        if path.startswith('/contents/') and '?ref=base' in path:
            name = path.split('/contents/', 1)[1].split('?')[0]
            content = self.base_files.get(name)
            return {'content': base64.b64encode(content.encode()).decode()} if content else None
        if path.startswith('/compare/'):
            return {'files': [{'filename': p, 'status': 'removed'} for p in self.removed], 'status': 'identical', 'ahead_by': 0}
        if path == '/git/trees' and method == 'POST':
            assert all(entry['sha'] is None for entry in payload['tree'])
            self.pending = [entry['path'] for entry in payload['tree']]
            return {'sha': 'tree'}
        if path.startswith('/git/refs/heads/') and method == 'PATCH':
            assert payload['force'] is False
            self.head = payload['sha']
            if self.head == 'commit': self.removed = self.pending[:]
            return {}
        return super().request(method, path, payload, **kwargs)

def test_deletion_removes_both_files_and_reuses_pr():
    gh = DeleteFake()
    result = gh.submit_transformation_deletion('pipeline', 'pipeline.yaml', 'pipeline yaml', 'sales', 'select 1')
    assert set(gh.removed) == set(gh.base_files)
    assert result == gh.submit_transformation_deletion('pipeline', 'pipeline.yaml', 'pipeline yaml', 'sales', 'select 1')

def test_deletion_rejects_stale_model_before_creating_branch():
    gh = DeleteFake()
    with pytest.raises(PipelineConflict, match='changed'):
        gh.submit_transformation_deletion('pipeline', 'pipeline.yaml', 'pipeline yaml', 'sales', 'stale sql')
    assert gh.head is None
