#!/usr/bin/env python3
"""Evidence and resumable delivery for registered workspaces; no ERP DB or LLM calls."""
import argparse
from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import time
import uuid

# Also loaded by file path in lifecycle tests and reviewed external operators.
sys.path.insert(0, str(Path(__file__).resolve().parent))
from task_factory_admission import Operator


def now():
    return datetime.now(timezone.utc).isoformat()


def command(args, cwd):
    return subprocess.check_output(args, cwd=cwd, text=True, stderr=subprocess.PIPE,
                                   timeout=60).strip()


class Factory:
    def __init__(self, repo, task):
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", task):
            raise ValueError("invalid task id")
        self.repo = Path(repo).resolve()
        common = Path(command(["git", "rev-parse", "--git-common-dir"], self.repo))
        self.registry = (self.repo / common).resolve() / "task-workspaces"
        records = [self.registry / state / f"{task}.json" for state in
                   ("active", "delivered", "blocked", "closed", "discarded")]
        records = [p for p in records if p.is_file()]
        if len(records) != 1:
            raise ValueError("task must have exactly one lifecycle record")
        self.record_path = records[0]
        self.record = json.loads(self.record_path.read_text())
        self.worktree = Path(self.record["worktree"])
        self.task = task
        self.path = self.registry / "factory" / f"{task}.json"
        self.lock_path = self.registry / "locks" / f"factory-{task}.lock"

    @contextmanager
    def lock(self, production=False, handoff=False):
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        environment_lock = self.registry / "locks/factory-production.lock"
        environment_owned = False
        try:
            self.lock_path.mkdir()
        except FileExistsError:
            raise ValueError("task execution locked; inspect owner before recovering") from None
        try:
            (self.lock_path / "pid").write_text(str(os.getpid()))
            if (self.registry / "locks/global.lock").exists():
                raise ValueError("lifecycle operation in progress")
            allowed = ("active", "delivered", "blocked") if handoff else ("active",)
            if not self.record_path.exists() or self.record_path.parent.name not in allowed:
                raise ValueError("only active tasks can advance; resume lifecycle ownership first")
            if production:
                try:
                    environment_lock.mkdir()
                except FileExistsError:
                    raise ValueError("production execution locked by another task") from None
                environment_owned = True
                (environment_lock / "owner").write_text(f"{self.task} pid={os.getpid()}")
            yield
        finally:
            if environment_owned:
                (environment_lock / "owner").unlink(missing_ok=True)
                environment_lock.rmdir()
            (self.lock_path / "pid").unlink(missing_ok=True)
            self.lock_path.rmdir()

    def read(self):
        return json.loads(self.path.read_text())

    def save(self, data):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self.path.with_suffix(f".{os.getpid()}.tmp")
        with temporary.open("w") as stream:
            os.chmod(temporary, 0o600)
            json.dump(data, stream, indent=2, ensure_ascii=False)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        temporary.replace(self.path)
        directory = os.open(self.path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)

    def git(self, *args):
        return command(["git", *args], self.worktree)

    def head(self, clean=False):
        if not self.worktree.exists():
            return command(["git", "rev-parse", "refs/heads/" + self.record["branch"]], self.repo)
        if self.git("branch", "--show-current") != self.record["branch"]:
            raise ValueError("workspace branch differs from registered owner")
        if clean and self.git("status", "--porcelain"):
            raise ValueError("workspace must be clean to record evidence")
        return self.git("rev-parse", "HEAD")

    def initialize(self, acceptance, authorization, delivery):
        with self.lock():
            if self.path.exists():
                raise ValueError("already enrolled; acceptance and authorization cannot be overwritten")
            if not acceptance.strip() or not authorization.strip():
                raise ValueError("acceptance and authorization are required")
            if delivery not in ("tooling", "production"):
                raise ValueError("invalid delivery")
            self.save(dict(schema=1, task=self.task, acceptance=acceptance,
                           authorization=authorization, delivery=delivery,
                           created_at=now(), events=[]))

    def stages(self):
        return ["local", "review", "ci", "integration"] + (
            ["deploy"] if self.read()["delivery"] == "production" else []) + ["verify", "cleanup"]

    def valid_events(self, sha):
        stages = self.stages()
        valid = {}
        for event in self.read()["events"]:
            if event["sha"] != sha:
                continue
            index = stages.index(event["stage"])
            for stage in stages[index:]:
                valid.pop(stage, None)
            log_valid = True
            if event.get("log"):
                path = Path(event["log"])
                log_valid = path.is_file() and hashlib.sha256(path.read_bytes()).hexdigest() == event.get("log_sha256")
            if event["result"] == "passed" and log_valid and all(s in valid for s in stages[:index]):
                valid[event["stage"]] = event
        return valid

    def status(self):
        data = self.read()
        terminal = self.record_path.parent.name in ("closed", "discarded")
        sha = (data["events"][-1]["sha"] if data["events"] else None) if terminal else self.head()
        valid = self.valid_events(sha)
        dirty = False if terminal else bool(self.git("status", "--porcelain"))
        next_step = next((s for s in self.stages() if s not in valid), "close")
        if data.get("supersession") and not terminal and not dirty:
            self.validate_supersession(data["supersession"], sha, refresh=False)
            next_step = "close"
        return data | dict(lifecycle=self.record_path.parent.name, sha=sha, dirty=dirty,
                           next_step=None if terminal else ("local" if dirty else next_step),
                           executing=self.lock_path.exists(), completed=list(valid))

    def require(self, stage, sha):
        if self.read().get("supersession"):
            raise ValueError("task superseded; original execution history is sealed")
        stages = self.stages()
        if stage not in stages:
            raise ValueError("stage does not apply to this delivery")
        valid = self.valid_events(sha)
        missing = [s for s in stages[:stages.index(stage)] if s not in valid]
        if missing:
            raise ValueError("missing current evidence: " + ", ".join(missing))
        return valid

    def append(self, event):
        data = self.read()
        data["events"].append(event)
        self.save(data)

    def run(self, stage, args, timeout, note, revision=None, admission_timeout=None):
        if stage not in ("local", "review", "deploy", "verify", "cleanup"):
            raise ValueError("CI and integration must be observed through GitHub")
        if not args or not note.strip() or not 1 <= timeout <= 3600:
            raise ValueError("command, observation note and timeout 1..3600 are required")
        if admission_timeout is not None and (stage != "deploy" or self.read()["delivery"] != "production"
                                             or type(admission_timeout) is not int or not 1 <= admission_timeout <= 3600):
            raise ValueError("admission requires production deploy and timeout 1..3600")
        with self.lock(production=stage in ("deploy", "verify") and self.read()["delivery"] == "production"):
            sha = self.head(clean=True)
            valid = self.require(stage, sha)
            production = self.read()["delivery"] == "production"
            if production and stage in ("deploy", "verify"):
                if revision != valid["integration"]["release_sha"]:
                    raise ValueError("release revision must match observed merge commit")
            attempts = sum(e["sha"] == sha and e["stage"] == stage and e["result"] != "passed"
                           for e in self.read()["events"])
            if attempts >= 3:
                raise ValueError("retry limit reached; diagnose before a new revision")
            logs = self.path.parent / self.task
            logs.mkdir(exist_ok=True)
            if admission_timeout is not None:
                return self.run_admitted(args, timeout, note, revision, sha, logs, admission_timeout)
            log = logs / f"{stage}-{uuid.uuid4().hex}.log"
            event = dict(stage=stage, sha=sha, result="running", started_at=now(),
                         command=args, note=note, log=str(log), release_sha=revision)
            self.append(event)
            started = time.monotonic()
            exit_code = 127
            with log.open("w") as output:
                os.chmod(log, 0o600)
                try:
                    process = subprocess.Popen(args, cwd=self.worktree, stdout=output,
                                               stderr=subprocess.STDOUT, start_new_session=True)
                    try:
                        exit_code = process.wait(timeout=timeout)
                    except (subprocess.TimeoutExpired, KeyboardInterrupt):
                        os.killpg(process.pid, signal.SIGKILL)
                        process.wait()
                        exit_code = 124
                except OSError as error:
                    output.write(str(error))
            try:
                unchanged = self.head(clean=True) == sha
            except ValueError:
                unchanged = False
            runtime_ok = not (production and stage == "verify") or revision in log.read_text(errors="replace")
            passed = exit_code == 0 and unchanged and runtime_ok
            data = self.read()
            data["events"][-1].update(result="passed" if passed else "failed", exit_code=exit_code,
                finished_at=now(), duration_seconds=round(time.monotonic() - started, 3),
                log_sha256=hashlib.sha256(log.read_bytes()).hexdigest(),
                unchanged=unchanged, runtime_revision_observed=runtime_ok if production and stage == "verify" else None)
            self.save(data)
            return passed

    def run_admitted(self, args, timeout, note, revision, sha, logs, admission_timeout):
        """Called only under both Factory locks, after the unchanged attempt cap.

        Admission observations are separate from deploy history. The command is
        launched exactly once and must own native leases through READY/GO/deploy.
        This protocol does not authorize a command or attest its native checks.
        """
        binding = dict(task=self.task, head=sha, release=revision, challenge=uuid.uuid4().hex)
        log = logs / f"admission-{binding['challenge']}.log"
        started = time.monotonic()
        owner = self.record_path.read_bytes()
        data = self.read()
        data.setdefault("admissions", []).append(dict(binding=binding, result="running",
            started_at=now(), command=args, note=note, log=str(log)))
        self.save(data)
        operator = None
        deployed = False
        exit_code = 127
        failure = None
        with log.open("wb") as output:
            os.chmod(log, 0o600)
            try:
                operator = Operator(args, self.worktree, output, binding, admission_timeout)
                operator.ready()
                if not self.record_path.exists() or self.record_path.read_bytes() != owner:
                    raise ValueError("admission_owner_changed")
                if self.head(clean=True) != sha:
                    raise ValueError("admission_head_changed")
                valid = self.require("deploy", sha)
                if valid["integration"]["release_sha"] != revision:
                    raise ValueError("admission_release_changed")
                observed = self.github_pr(valid["ci"]["pr"])
                self.validate_ci(observed, sha)
                if observed["state"] != "MERGED" or observed.get("mergeCommit", {}).get("oid") != revision:
                    raise ValueError("admission_merge_changed")
                if operator.process.poll() is not None or time.monotonic() >= operator.deadline:
                    raise ValueError("admission_expired_before_go")
                # Durable intent precedes GO; the existing Supervisor still
                # rechecks live workers, Point and pins before STOP_INTENT.
                self.append(dict(stage="deploy", sha=sha, result="running", started_at=now(),
                    command=args, note=note, log=str(log), release_sha=revision,
                    admission_challenge=binding["challenge"]))
                deployed = True
                exit_code = operator.deploy(timeout)
            except (Exception, KeyboardInterrupt) as error:
                failure = type(error).__name__  # Never log potentially sensitive exception text.
            finally:
                if operator is not None:
                    operator.close()
        try:
            unchanged = self.head(clean=True) == sha
        except (ValueError, OSError, subprocess.SubprocessError):
            unchanged = False
        passed = deployed and exit_code == 0 and unchanged and failure is None
        data = self.read()
        digest = hashlib.sha256(log.read_bytes()).hexdigest()
        data["admissions"][-1].update(result="admitted" if deployed else "rejected",
            finished_at=now(), duration_seconds=round(time.monotonic() - started, 3),
            log_sha256=digest, error_type=failure)
        if deployed:
            data["events"][-1].update(result="passed" if passed else "failed", exit_code=exit_code,
                finished_at=now(), duration_seconds=round(time.monotonic() - started, 3),
                log_sha256=digest, unchanged=unchanged, runtime_revision_observed=None)
        self.save(data)
        return passed

    def github_pr(self, pr):
        origin = command(["git", "remote", "get-url", "origin"], self.repo)
        match = re.fullmatch(r"(?:https://github.com/|git@github.com:)([^/]+/[^/]+?)(?:\.git)?", origin)
        if not match:
            raise ValueError("origin must identify the GitHub repository")
        observed = json.loads(command(["gh", "pr", "view", str(pr), "--repo", match[1], "--json",
            "headRefOid,baseRefName,state,mergeCommit,url,statusCheckRollup"], self.repo))
        if not observed["url"].startswith(f"https://github.com/{match[1]}/pull/"):
            raise ValueError("PR belongs to a different repository")
        return observed

    @staticmethod
    def validate_ci(pr, sha):
        if pr["headRefOid"] != sha or pr["baseRefName"] != "main":
            raise ValueError("PR revision or base differs from task")
        checks = pr["statusCheckRollup"] or []
        required = [c for c in checks if c.get("name") == "test"]
        if len(required) != 1 or required[0].get("conclusion") != "SUCCESS":
            raise ValueError("required test check must succeed on current SHA")
        for check in checks:
            if "conclusion" in check:
                ok = check.get("status") == "COMPLETED" and check["conclusion"] in ("SUCCESS", "SKIPPED", "NEUTRAL")
            else:
                ok = check.get("state") == "SUCCESS"
            if not ok:
                raise ValueError("CI contains failed or pending checks")

    def check_ci(self, pr):
        with self.lock():
            sha = self.head(clean=True)
            self.require("ci", sha)
            try:
                observed = self.github_pr(pr)
                self.validate_ci(observed, sha)
            except (ValueError, OSError, subprocess.SubprocessError) as error:
                self.append(dict(stage="ci", sha=sha, result="failed", finished_at=now(),
                                 pr=str(pr), error=str(error)))
                raise
            self.append(dict(stage="ci", sha=sha, result="passed", finished_at=now(),
                             pr=observed["url"], checks=observed["statusCheckRollup"]))

    def fetch_main(self):
        command(["git", "fetch", "origin", "main", "--quiet"], self.repo)

    def integration(self):
        with self.lock():
            sha = self.head(clean=True)
            valid = self.require("integration", sha)
            observed = self.github_pr(valid["ci"]["pr"])
            self.validate_ci(observed, sha)
            if observed["state"] != "MERGED" or not observed["mergeCommit"]:
                raise ValueError("PR has not been merged")
            release = observed["mergeCommit"]["oid"]
            self.fetch_main()
            command(["git", "merge-base", "--is-ancestor", release, "origin/main"], self.repo)
            self.append(dict(stage="integration", sha=sha, result="passed", finished_at=now(),
                             release_sha=release, pr=observed["url"]))

    def validate_supersession(self, entry, sha, refresh=True):
        if entry["sha"] != sha or not entry["authorization"].strip():
            raise ValueError("supersession revision or authorization differs")
        if entry["successor"] == self.task:
            raise ValueError("a task cannot supersede itself")
        evidence = Path(entry["evidence"])
        if not evidence.is_file() or hashlib.sha256(evidence.read_bytes()).hexdigest() != entry["evidence_sha256"]:
            raise ValueError("supersession evidence changed")
        proof = json.loads(evidence.read_text())
        if proof.get("acceptance") != self.read()["acceptance"] or not proof.get("coverage", "").strip():
            raise ValueError("explicit coverage of original acceptance required")
        resources = proof.get("resources", {})
        if not resources.get("owner", "").strip() or not isinstance(resources.get("inventory"), list) or not resources["inventory"]:
            raise ValueError("resource inventory and owner required")
        datetime.strptime(resources.get("review_date", ""), "%Y-%m-%d")
        successor = Factory(self.repo, entry["successor"])
        if successor.lock_path.exists() or successor.record_path.parent.name != "closed" or successor.record.get("status") != "merged":
            raise ValueError("successor must be closed and unlocked")
        if hashlib.sha256(successor.path.read_bytes()).hexdigest() != entry["successor_sha256"]:
            raise ValueError("successor evidence changed")
        data = successor.read()
        if data.get("supersession") or data["delivery"] != self.read()["delivery"]:
            raise ValueError("successor chains and delivery downgrades are not allowed")
        original = self.valid_events(sha)
        valid = successor.valid_events(entry["successor_head"])
        if "integration" not in original or any(s not in valid for s in successor.stages()):
            raise ValueError("original integration and complete successor evidence required")
        release = original["integration"]["release_sha"]
        next_release = valid["integration"]["release_sha"]
        if original["ci"]["pr"] == valid["ci"]["pr"]:
            raise ValueError("successor must have a distinct integrated PR")
        if refresh:
            self.fetch_main()
            for factory, events, head in ((self, original, sha), (successor, valid, entry["successor_head"])):
                observed = factory.github_pr(events["ci"]["pr"])
                factory.validate_ci(observed, head)
                if observed["url"] != events["ci"]["pr"] or observed["state"] != "MERGED" or not observed["mergeCommit"] or observed["mergeCommit"]["oid"] != events["integration"]["release_sha"]:
                    raise ValueError("supersession merge evidence changed")
        command(["git", "merge-base", "--is-ancestor", release, next_release], self.repo)
        command(["git", "merge-base", "--is-ancestor", next_release, "origin/main"], self.repo)

    def supersede(self, successor_task, authorization, evidence):
        with self.lock(handoff=True):
            data = self.read()
            if data.get("supersession"):
                raise ValueError("supersession cannot be overwritten")
            successor = Factory(self.repo, successor_task)
            events = successor.read()["events"]
            if not events:
                raise ValueError("successor has no evidence")
            entry = dict(sha=self.head(clean=True), successor=successor_task,
                         successor_head=events[-1]["sha"], authorization=authorization,
                         successor_sha256=hashlib.sha256(successor.path.read_bytes()).hexdigest(),
                         evidence=str(evidence.resolve()),
                         evidence_sha256=hashlib.sha256(evidence.read_bytes()).hexdigest(),
                         recorded_at=now())
            self.validate_supersession(entry, entry["sha"])
            # Separate administrative decision: never rewrite a failed stage as passed.
            logs = self.path.parent / self.task
            logs.mkdir(exist_ok=True)
            saved = logs / f"supersession-{uuid.uuid4().hex}.json"
            with saved.open("xb") as stream:
                os.chmod(saved, 0o600)
                stream.write(evidence.read_bytes())
            entry["evidence"] = str(saved)
            self.validate_supersession(entry, entry["sha"], refresh=False)
            data["supersession"] = entry
            self.save(data)

    def check_close(self, refresh=True):
        if self.lock_path.exists():
            raise ValueError("task execution is still locked")
        sha = self.head(clean=True)
        if self.read().get("supersession"):
            self.validate_supersession(self.read()["supersession"], sha, refresh)
            return
        valid = self.require("cleanup", sha)
        if "cleanup" not in self.valid_events(sha):
            raise ValueError("cleanup evidence required")
        if refresh:
            observed = self.github_pr(valid["ci"]["pr"])
            self.validate_ci(observed, sha)
            if observed["state"] != "MERGED" or not observed["mergeCommit"] or \
                    observed["mergeCommit"]["oid"] != valid["integration"]["release_sha"]:
                raise ValueError("merge evidence changed")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", type=Path, required=True)
    parser.add_argument("--task", required=True)
    sub = parser.add_subparsers(dest="action", required=True)
    init = sub.add_parser("init")
    init.add_argument("--acceptance", required=True)
    init.add_argument("--authorization", required=True)
    init.add_argument("--delivery", choices=("tooling", "production"), required=True)
    sub.add_parser("status")
    sub.add_parser("resume", help="Read-only: show current evidence and next permitted step")
    run = sub.add_parser("run")
    run.add_argument("--stage", choices=("local", "review", "deploy", "verify", "cleanup"), required=True)
    run.add_argument("--timeout", type=int, default=600)
    run.add_argument("--note", required=True)
    run.add_argument("--revision")
    run.add_argument("--admission-timeout", type=int,
                     help="Use a reviewed READY/GO operator before recording production deploy (seconds)")
    run.add_argument("command", nargs=argparse.REMAINDER)
    ci = sub.add_parser("ci")
    ci.add_argument("--pr", required=True)
    sub.add_parser("integration")
    sub.add_parser("check-close")
    supersede = sub.add_parser("supersede", help="Administrative closure by a verified, closed successor")
    supersede.add_argument("--successor", required=True)
    supersede.add_argument("--authorization", required=True)
    supersede.add_argument("--evidence", type=Path, required=True)
    args = parser.parse_args()
    try:
        factory = Factory(args.repo, args.task)
        if args.action == "init":
            factory.initialize(args.acceptance, args.authorization, args.delivery)
        elif args.action == "run":
            argv = args.command[1:] if args.command[:1] == ["--"] else args.command
            if not factory.run(args.stage, argv, args.timeout, args.note, args.revision, args.admission_timeout):
                print(json.dumps(factory.status(), ensure_ascii=False, indent=2))
                return 1
        elif args.action == "ci":
            factory.check_ci(args.pr)
        elif args.action == "integration":
            factory.integration()
        elif args.action == "supersede":
            factory.supersede(args.successor, args.authorization, args.evidence)
        elif args.action == "check-close":
            factory.check_close()
            return 0
        print(json.dumps(factory.status(), ensure_ascii=False, indent=2))
        return 0
    except (ValueError, OSError, subprocess.SubprocessError) as error:
        print(f"ERROR: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
