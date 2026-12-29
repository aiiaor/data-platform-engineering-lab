import base64
import os
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen
import json


class GitHubError(Exception):
    pass


class GitHubConfigurationError(GitHubError):
    pass


class PipelineConflict(Exception):
    pass


class GitHubClient:
    def __init__(self):
        self.token = os.getenv("GITHUB_TOKEN")
        self.repository = os.getenv("GITHUB_REPOSITORY")
        self.base = os.getenv("GITHUB_BASE_BRANCH", "main")
        if not self.token or not self.repository or len(self.repository.split("/")) != 2:
            raise GitHubConfigurationError("GitHub integration is not configured")
        self.owner = self.repository.split("/")[0]
        self.url = f"https://api.github.com/repos/{self.repository}"

    def request(self, method, path, payload=None, allow_missing=False, allow_conflict=False):
        data = json.dumps(payload).encode() if payload is not None else None
        request = Request(self.url + path, data=data, method=method, headers={
            "Accept": "application/vnd.github+json",
            "Authorization": f"Bearer {self.token}",
            "X-GitHub-Api-Version": "2022-11-28",
            "Content-Type": "application/json",
        })
        try:
            with urlopen(request, timeout=15) as response:
                return json.load(response)
        except HTTPError as exc:
            if allow_missing and exc.code == 404:
                return None
            if allow_conflict and exc.code == 422:
                return None
            raise GitHubError(f"GitHub request failed (HTTP {exc.code})") from exc
        except (URLError, TimeoutError, OSError) as exc:
            raise GitHubError("Unable to reach GitHub") from exc

    def submit(self, pipeline_id, yaml_text):
        path = f"data-pipelines/dags/config/pipelines/{pipeline_id}.yaml"
        encoded_path = quote(path, safe="/")
        branch = f"platform/pipeline-{pipeline_id}"
        ref = quote(self.base, safe="")
        existing = self.request("GET", f"/contents/{encoded_path}?ref={ref}", allow_missing=True)
        if existing is not None:
            raise PipelineConflict("A pipeline with this ID already exists on the base branch")

        pulls_query = urlencode({"state": "open", "head": f"{self.owner}:{branch}", "base": self.base})
        pulls = self.request("GET", f"/pulls?{pulls_query}")
        branch_ref = quote(branch, safe="")
        base_info = self.request("GET", f"/git/ref/heads/{ref}")
        base_sha = base_info["object"]["sha"]
        branch_info = self.request("GET", f"/git/ref/heads/{branch_ref}", allow_missing=True)
        if branch_info is None:
            self.request("POST", "/git/refs", {"ref": f"refs/heads/{branch}", "sha": base_sha}, allow_conflict=True)
            branch_info = self.request("GET", f"/git/ref/heads/{branch_ref}")

        branch_file = self.request("GET", f"/contents/{encoded_path}?ref={branch_ref}", allow_missing=True)
        if branch_file is not None:
            try:
                existing_text = base64.b64decode(branch_file["content"], validate=False).decode("utf-8")
            except (KeyError, ValueError, UnicodeError) as exc:
                raise GitHubError("Unable to read the existing pipeline branch") from exc
            if existing_text != yaml_text:
                raise PipelineConflict("An open submission with this ID has different configuration")
        elif pulls:
            raise PipelineConflict("The existing pull request does not contain this configuration")
        else:
            branch_sha = branch_info["object"]["sha"]
            comparison = self.request("GET", f"/compare/{base_sha}...{branch_sha}")
            diff = comparison.get("files")
            if not isinstance(diff, list):
                raise GitHubError("Unable to verify the pipeline branch")
            if diff:
                raise PipelineConflict("The pipeline branch contains unexpected changes")
            if branch_sha != base_sha:
                # Only fast-forward a branch with no commits of its own. A non-forced
                # update fails if the branch moves to an unrelated commit meanwhile.
                if comparison.get("status") != "behind" or comparison.get("ahead_by") != 0:
                    raise PipelineConflict("The pipeline branch contains unexpected changes")
                self.request("PATCH", f"/git/refs/heads/{branch_ref}", {"sha": base_sha, "force": False})
                current = self.request("GET", f"/git/ref/heads/{branch_ref}")
                if current["object"]["sha"] != base_sha:
                    raise PipelineConflict("The pipeline branch changed during submission")
            content = base64.b64encode(yaml_text.encode()).decode()
            self.request("PUT", f"/contents/{encoded_path}", {"message": f"Add pipeline {pipeline_id}", "content": content, "branch": branch})

        diff = self.request("GET", f"/compare/{ref}...{branch_ref}").get("files")
        if not isinstance(diff, list):
            raise GitHubError("Unable to verify the pipeline branch")
        if len(diff) != 1 or not isinstance(diff[0], dict) or diff[0].get("filename") != path or diff[0].get("status") != "added":
            raise PipelineConflict("The pipeline branch contains unexpected changes")

        if pulls:
            pr = pulls[0]
        else:
            pr = self.request("POST", "/pulls", {"title": f"Add pipeline {pipeline_id}", "head": branch, "base": self.base, "body": "Pipeline configuration submitted for review."})
        return {"pipeline_id": pipeline_id, "status": "awaiting_review", "pull_request_url": pr["html_url"], "pull_request_number": pr["number"]}

    def submit_transformation(self, pipeline_id, yaml_text, model_name, model_sql):
        """Create one commit containing both files, or reuse an identical open submission."""
        paths = {
            f"data-pipelines/dags/config/pipelines/{pipeline_id}.yaml": yaml_text,
            f"data-pipelines/dbt/order_analytics/models/platform/{model_name}.sql": model_sql,
        }
        ref = quote(self.base, safe="")
        branch = f"platform/pipeline-{pipeline_id}"
        branch_ref = quote(branch, safe="")
        base = self.request("GET", f"/git/ref/heads/{ref}")["object"]["sha"]
        for path in paths:
            if self.request("GET", f"/contents/{quote(path, safe='/')}?ref={base}", allow_missing=True) is not None:
                raise PipelineConflict("A pipeline or model with this name already exists on the base branch")
        base_commit = self.request("GET", f"/git/commits/{base}")
        tree = self.request("GET", f"/git/trees/{base_commit['tree']['sha']}?recursive=1")
        if tree.get("truncated") or not isinstance(tree.get("tree"), list):
            raise GitHubError("Unable to verify existing dbt models")
        model_dir = "data-pipelines/dbt/order_analytics/models/"
        if any(entry.get("type") == "blob" and entry.get("path", "").startswith(model_dir)
               and entry["path"].rsplit("/", 1)[-1] == f"{model_name}.sql" for entry in tree["tree"]):
            raise PipelineConflict("A dbt model with this name already exists on the base branch")
        info = self.request("GET", f"/git/ref/heads/{branch_ref}", allow_missing=True)
        if info is None:
            self.request("POST", "/git/refs", {"ref": f"refs/heads/{branch}", "sha": base}, allow_conflict=True)
            info = self.request("GET", f"/git/ref/heads/{branch_ref}")
        head = info["object"]["sha"]
        comparison = self.request("GET", f"/compare/{base}...{head}")
        diff = comparison.get("files")
        if not isinstance(diff, list):
            raise GitHubError("Unable to verify the pipeline branch")
        expected = {(path, "added") for path in paths}
        actual = {(entry.get("filename"), entry.get("status")) for entry in diff if isinstance(entry, dict)}
        if diff:
            if len(diff) != len(paths) or actual != expected:
                raise PipelineConflict("The pipeline branch contains unexpected changes")
            for path, content in paths.items():
                item = self.request("GET", f"/contents/{quote(path, safe='/')}?ref={head}")
                try:
                    existing = base64.b64decode(item["content"]).decode("utf-8")
                except (KeyError, TypeError, ValueError, UnicodeError) as exc:
                    raise GitHubError("Unable to read the existing pipeline branch") from exc
                if existing != content:
                    raise PipelineConflict("An open submission with this ID has different configuration")
        else:
            if head != base:
                if comparison.get("status") != "behind" or comparison.get("ahead_by") != 0:
                    raise PipelineConflict("The pipeline branch contains unexpected changes")
                self.request("PATCH", f"/git/refs/heads/{branch_ref}", {"sha": base, "force": False})
            new_tree = self.request("POST", "/git/trees", {"base_tree": base_commit["tree"]["sha"], "tree": [
                {"path": path, "mode": "100644", "type": "blob", "content": content}
                for path, content in paths.items()
            ]})
            new_commit = self.request("POST", "/git/commits", {"message": f"Add transformation pipeline {pipeline_id}", "tree": new_tree["sha"], "parents": [base]})
            self.request("PATCH", f"/git/refs/heads/{branch_ref}", {"sha": new_commit["sha"], "force": False})
        # Verify the branch before creating or reusing a PR.
        final = self.request("GET", f"/compare/{ref}...{branch_ref}").get("files")
        if not isinstance(final, list) or len(final) != len(paths) or {(x.get("filename"), x.get("status")) for x in final if isinstance(x, dict)} != expected:
            raise PipelineConflict("The pipeline branch contains unexpected changes")
        query = urlencode({"state": "open", "head": f"{self.owner}:{branch}", "base": self.base})
        pulls = self.request("GET", f"/pulls?{query}")
        pr = pulls[0] if pulls else self.request("POST", "/pulls", {"title": f"Add transformation pipeline {pipeline_id}", "head": branch, "base": self.base, "body": "Transformation pipeline and dbt model submitted for review."})
        return {"pipeline_id": pipeline_id, "status": "awaiting_review", "pull_request_url": pr["html_url"], "pull_request_number": pr["number"]}

    def submit_transformation_deletion(self, pipeline_id, filename, expected_yaml, model_name, expected_model):
        """Propose removing the definition and its model in one commit."""
        if not filename.endswith(".yaml") or "/" in filename or "\\" in filename:
            raise PipelineConflict("Invalid pipeline definition path")
        paths = {f"data-pipelines/dags/config/pipelines/{filename}": expected_yaml,
                 f"data-pipelines/dbt/order_analytics/models/platform/{model_name}.sql": expected_model}
        ref = quote(self.base, safe="")
        branch = f"platform/delete-{pipeline_id}"
        branch_ref = quote(branch, safe="")
        base = self.request("GET", f"/git/ref/heads/{ref}")["object"]["sha"]
        for path, expected in paths.items():
            item = self.request("GET", f"/contents/{quote(path, safe='/')}?ref={base}", allow_missing=True)
            if item is None:
                raise PipelineConflict("The pipeline definition or model no longer exists on the base branch")
            try:
                content = base64.b64decode(item["content"]).decode("utf-8")
            except (KeyError, TypeError, ValueError, UnicodeError) as exc:
                raise GitHubError("Unable to read the pipeline files from GitHub") from exc
            if content != expected:
                raise PipelineConflict("The pipeline definition or model changed on GitHub; refresh before deleting")
        info = self.request("GET", f"/git/ref/heads/{branch_ref}", allow_missing=True)
        if info is None:
            self.request("POST", "/git/refs", {"ref": f"refs/heads/{branch}", "sha": base}, allow_conflict=True)
            info = self.request("GET", f"/git/ref/heads/{branch_ref}")
        head = info["object"]["sha"]
        comparison = self.request("GET", f"/compare/{base}...{head}")
        diff = comparison.get("files")
        if not isinstance(diff, list):
            raise GitHubError("Unable to verify the deletion branch")
        expected_diff = {(path, "removed") for path in paths}
        actual = {(item.get("filename"), item.get("status")) for item in diff if isinstance(item, dict)}
        if diff:
            if len(diff) != len(paths) or actual != expected_diff:
                raise PipelineConflict("The deletion branch contains unexpected changes")
        else:
            if head != base:
                if comparison.get("status") != "behind" or comparison.get("ahead_by") != 0:
                    raise PipelineConflict("The deletion branch contains unexpected changes")
                self.request("PATCH", f"/git/refs/heads/{branch_ref}", {"sha": base, "force": False})
            commit = self.request("GET", f"/git/commits/{base}")
            tree = self.request("POST", "/git/trees", {"base_tree": commit["tree"]["sha"], "tree": [
                {"path": path, "mode": "100644", "type": "blob", "sha": None} for path in paths
            ]})
            new_commit = self.request("POST", "/git/commits", {"message": f"Remove transformation pipeline {pipeline_id}", "tree": tree["sha"], "parents": [base]})
            self.request("PATCH", f"/git/refs/heads/{branch_ref}", {"sha": new_commit["sha"], "force": False})
        diff = self.request("GET", f"/compare/{ref}...{branch_ref}").get("files")
        if not isinstance(diff, list) or len(diff) != len(paths) or {(x.get("filename"), x.get("status")) for x in diff if isinstance(x, dict)} != expected_diff:
            raise PipelineConflict("The deletion branch contains unexpected changes")
        query = urlencode({"state": "open", "head": f"{self.owner}:{branch}", "base": self.base})
        pulls = self.request("GET", f"/pulls?{query}")
        pr = pulls[0] if pulls else self.request("POST", "/pulls", {"title": f"Remove transformation pipeline {pipeline_id}", "head": branch, "base": self.base, "body": "Remove this pipeline and dbt model after review. Check downstream dependencies before merging."})
        return {"pipeline_id": pipeline_id, "status": "awaiting_review", "pull_request_url": pr["html_url"], "pull_request_number": pr["number"]}

    def submit_edit(self, pipeline_id, files):
        """Open or reuse a PR with only the requested edits to current files."""
        base_ref = quote(self.base, safe="")
        branch = f"platform/edit-{pipeline_id}"
        branch_ref = quote(branch, safe="")
        base = self.request("GET", f"/git/ref/heads/{base_ref}")["object"]["sha"]
        changed = {path: new for path, (old, new) in files.items() if old != new}
        if not changed:
            raise PipelineConflict("No changes to submit")
        for path, (old, _) in files.items():
            item = self.request("GET", f"/contents/{quote(path, safe='/')}?ref={base}", allow_missing=True)
            if item is None:
                raise PipelineConflict("The pipeline files changed on GitHub; refresh before editing")
            try:
                actual = base64.b64decode(item["content"]).decode("utf-8")
            except (KeyError, TypeError, ValueError, UnicodeError) as exc:
                raise GitHubError("Unable to read the pipeline files from GitHub") from exc
            if actual != old:
                raise PipelineConflict("The pipeline files changed on GitHub; refresh before editing")
        info = self.request("GET", f"/git/ref/heads/{branch_ref}", allow_missing=True)
        if info is None:
            self.request("POST", "/git/refs", {"ref": f"refs/heads/{branch}", "sha": base}, allow_conflict=True)
            info = self.request("GET", f"/git/ref/heads/{branch_ref}")
        head = info["object"]["sha"]
        comparison = self.request("GET", f"/compare/{base}...{head}")
        diff = comparison.get("files")
        if not isinstance(diff, list):
            raise GitHubError("Unable to verify the edit branch")
        expected = {(path, "modified") for path in changed}
        actual_diff = {(entry.get("filename"), entry.get("status")) for entry in diff if isinstance(entry, dict)}
        if diff:
            if len(diff) != len(expected) or actual_diff != expected:
                raise PipelineConflict("The edit branch contains unexpected changes")
            for path, wanted in changed.items():
                item = self.request("GET", f"/contents/{quote(path, safe='/')}?ref={head}")
                try:
                    content = base64.b64decode(item["content"]).decode("utf-8")
                except (KeyError, TypeError, ValueError, UnicodeError) as exc:
                    raise GitHubError("Unable to read the edit branch") from exc
                if content != wanted:
                    raise PipelineConflict("An existing edit has different changes")
        else:
            if head != base:
                if comparison.get("status") != "behind" or comparison.get("ahead_by") != 0:
                    raise PipelineConflict("The edit branch contains unexpected changes")
                self.request("PATCH", f"/git/refs/heads/{branch_ref}", {"sha": base, "force": False})
            commit = self.request("GET", f"/git/commits/{base}")
            tree = self.request("POST", "/git/trees", {"base_tree": commit["tree"]["sha"], "tree": [
                {"path": path, "mode": "100644", "type": "blob", "content": content}
                for path, content in changed.items()
            ]})
            new_commit = self.request("POST", "/git/commits", {"message": f"Edit pipeline {pipeline_id}", "tree": tree["sha"], "parents": [base]})
            self.request("PATCH", f"/git/refs/heads/{branch_ref}", {"sha": new_commit["sha"], "force": False})
        if self.request("GET", f"/git/ref/heads/{base_ref}")["object"]["sha"] != base:
            raise PipelineConflict("The base branch changed; refresh before editing")
        final = self.request("GET", f"/compare/{base_ref}...{branch_ref}").get("files")
        if not isinstance(final, list) or len(final) != len(expected) or {(x.get("filename"), x.get("status")) for x in final if isinstance(x, dict)} != expected:
            raise PipelineConflict("The edit branch contains unexpected changes")
        query = urlencode({"state": "open", "head": f"{self.owner}:{branch}", "base": self.base})
        pulls = self.request("GET", f"/pulls?{query}")
        pr = pulls[0] if pulls else self.request("POST", "/pulls", {"title": f"Edit pipeline {pipeline_id}", "head": branch, "base": self.base, "body": "Pipeline changes submitted for review. The destination configuration remains unchanged."})
        return {"pipeline_id": pipeline_id, "status": "awaiting_review", "pull_request_url": pr["html_url"], "pull_request_number": pr["number"]}

    def submit_deletion(self, pipeline_id, filename, expected_content):
        """Open or reuse a PR that only removes the currently synced definition."""
        if not filename.endswith(".yaml") or "/" in filename or "\\" in filename:
            raise PipelineConflict("Invalid pipeline definition path")
        path = f"data-pipelines/dags/config/pipelines/{filename}"
        encoded_path = quote(path, safe="/")
        base_ref = quote(self.base, safe="")
        branch = f"platform/delete-{pipeline_id}"
        branch_ref = quote(branch, safe="")

        base_file = self.request("GET", f"/contents/{encoded_path}?ref={base_ref}", allow_missing=True)
        if base_file is None:
            raise PipelineConflict("The pipeline definition no longer exists on the base branch")
        try:
            base_content = base64.b64decode(base_file["content"]).decode("utf-8")
            file_sha = base_file["sha"]
        except (KeyError, TypeError, ValueError, UnicodeError) as exc:
            raise GitHubError("Unable to read the pipeline definition from GitHub") from exc
        if base_content != expected_content:
            raise PipelineConflict("The pipeline definition changed on GitHub; refresh before deleting")

        base_info = self.request("GET", f"/git/ref/heads/{base_ref}")
        base_sha = base_info["object"]["sha"]
        branch_info = self.request("GET", f"/git/ref/heads/{branch_ref}", allow_missing=True)
        if branch_info is None:
            self.request("POST", "/git/refs", {"ref": f"refs/heads/{branch}", "sha": base_sha})
            branch_sha = base_sha
        else:
            branch_sha = branch_info["object"]["sha"]

        compare_path = f"/compare/{base_ref}...{branch_ref}"
        diff = self.request("GET", compare_path).get("files")
        if not isinstance(diff, list):
            raise GitHubError("Unable to verify the deletion branch")
        if not diff:
            if branch_sha != base_sha:
                raise PipelineConflict("The deletion branch is not based on the current Git revision")
            self.request("DELETE", f"/contents/{encoded_path}", {
                "message": f"Remove pipeline {pipeline_id}", "sha": file_sha, "branch": branch,
            })
            diff = self.request("GET", compare_path).get("files")
        if not isinstance(diff, list) or len(diff) != 1 or not isinstance(diff[0], dict) or diff[0].get("filename") != path or diff[0].get("status") != "removed":
            raise PipelineConflict("The deletion branch contains unexpected changes")

        pulls_query = urlencode({"state": "open", "head": f"{self.owner}:{branch}", "base": self.base})
        pulls = self.request("GET", f"/pulls?{pulls_query}")
        if pulls:
            pr = pulls[0]
        else:
            pr = self.request("POST", "/pulls", {
                "title": f"Remove pipeline {pipeline_id}", "head": branch, "base": self.base,
                "body": "Remove this pipeline configuration after review.",
            })
        return {"pipeline_id": pipeline_id, "status": "awaiting_review", "pull_request_url": pr["html_url"], "pull_request_number": pr["number"]}
