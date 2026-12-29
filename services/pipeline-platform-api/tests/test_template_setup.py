import base64
import json
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[3]
SCRIPT = ROOT / 'scripts' / 'render_lab_config.py'
sys.path.insert(0, str(ROOT / 'scripts'))
import install_github_app_token as token_script


def config_text(repository='example-owner/independent-platform', branch='feature/lab'):
    return f'''[github]
repository = "{repository}"
branch = "{branch}"
[images]
platform_api = "platform-api:test"
airflow_repository = "airflow-dbt"
airflow_tag = "test"
example_api_repository = "registry.example/test-api"
example_api_tag = "test"
'''


def render(tmp_path, text):
    config = tmp_path / 'config.toml'; config.write_text(text)
    out = tmp_path / 'output'
    result = subprocess.run([sys.executable, str(SCRIPT), '--config', str(config), '--output-dir', str(out)], capture_output=True, text=True)
    return result, out


def test_render_keeps_every_component_on_the_new_repository_and_branch(tmp_path):
    result, out = render(tmp_path, config_text())
    assert result.returncode == 0, result.stderr
    deployment = yaml.safe_load((out / 'pipeline-platform-api-deployment.yaml').read_text())
    containers = deployment['spec']['template']['spec']['containers']
    app = next(x for x in containers if x['name'] == 'pipeline-platform-api')
    sync = next(x for x in containers if x['name'] == 'git-sync')
    env = {x['name']: x.get('value') for x in app['env']}
    assert env['GITHUB_REPOSITORY'] == 'example-owner/independent-platform'
    assert env['GITHUB_BASE_BRANCH'] == 'feature/lab'
    assert '--repo=https://github.com/example-owner/independent-platform.git' in sync['args']
    assert '--ref=feature/lab' in sync['args']
    assert app['image'] == 'platform-api:test'
    airflow = yaml.safe_load((out / 'airflow-values.yaml').read_text())
    assert airflow['dags']['gitSync']['repo'] == 'https://github.com/example-owner/independent-platform.git'
    assert airflow['dags']['gitSync']['ref'] == airflow['dags']['gitSync']['branch'] == 'feature/lab'
    assert airflow['defaultAirflowRepository'] == 'airflow-dbt' and airflow['defaultAirflowTag'] == 'test'
    example = yaml.safe_load((out / 'example-api-values.yaml').read_text())
    assert example['image']['repository'] == 'registry.example/test-api' and example['image']['tag'] == 'test'
    argo = yaml.safe_load((out / 'pipeline-api-argocd.yaml').read_text())['spec']['source']
    assert argo['repoURL'] == 'https://github.com/example-owner/independent-platform.git'
    assert argo['targetRevision'] == 'feature/lab'
    assert {x['name']: x['value'] for x in argo['helm']['parameters']} == {'image.repository': 'registry.example/test-api', 'image.tag': 'test'}
    assert all('aiiaor' not in p.read_text().lower() and '__GITHUB_' not in p.read_text() for p in out.iterdir())


@pytest.mark.parametrize('text', [
    config_text('YOUR_GITHUB_USERNAME/YOUR_REPOSITORY'),
    config_text('https://github.com/owner/repo'),
    config_text('owner/repo', 'bad..branch'),
    config_text().replace('platform-api:test', 'image\"\ninvalid: yes'),
    config_text() + '\nextra_secret = "not-allowed"\n',
])
def test_invalid_config_is_rejected_before_writing(tmp_path, text):
    result, out = render(tmp_path, text)
    assert result.returncode != 0
    assert not out.exists()


def test_install_token_is_repository_scoped_and_secret_stays_off_command_line(monkeypatch, tmp_path):
    requests, commands = [], []
    def github(url, token, payload=None):
        requests.append((url, payload))
        if payload is None: return {'account': {'login': 'Example-Owner'}}
        return {'token': 'fake-token', 'expires_at': '2027-01-01T00:00:00Z', 'permissions': {'contents': 'write', 'pull_requests': 'write'}}
    def run(args, **kwargs):
        commands.append((args, kwargs))
        return SimpleNamespace(stdout=b'signature')
    monkeypatch.setattr(token_script, 'request_github', github)
    monkeypatch.setattr(token_script.subprocess, 'run', run)
    assert token_script.install(1, 2, tmp_path / 'key.pem', 'example-owner/independent-platform') == '2027-01-01T00:00:00Z'
    assert requests[1][1] == {'repositories': ['independent-platform']}
    assert 'fake-token' not in str(commands[1][0])
    secret = json.loads(commands[1][1]['input'])
    assert base64.b64decode(secret['data']['token']).decode() == 'fake-token'
    assert secret['metadata']['name'] == 'github-platform-api-credentials'
    assert '--server-side' in commands[1][0]


def test_install_token_rejects_wrong_owner_before_requesting_token(monkeypatch, tmp_path):
    requests = []
    monkeypatch.setattr(token_script, 'request_github', lambda url, token, payload=None: (requests.append(url), {'account': {'login': 'someone-else'}})[1])
    monkeypatch.setattr(token_script.subprocess, 'run', lambda *a, **k: SimpleNamespace(stdout=b'signature'))
    with pytest.raises(ValueError, match='owner'):
        token_script.install(1, 2, tmp_path / 'key.pem', 'example-owner/independent-platform')
    assert len(requests) == 1


def test_ci_image_name_is_unique_to_the_repository():
    workflow = (ROOT / '.github/workflows/ci.yml').read_text()
    assert 'images: ghcr.io/${{ github.repository }}-pipeline-status-api' in workflow
    assert 'images: ghcr.io/${{ github.repository_owner }}/pipeline-status-api' not in workflow
