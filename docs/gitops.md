# GitOps (optional)

Cluster specs can live in a git repository on the internal git server
(GitLab, Gitea, Forgejo, ...). Git is the review step; the controller stays
the source of truth for versions, secrets, rollouts and four-eyes approval.

## Repository layout

Any directory layout works. A file is a cluster spec when it is named
`cluster.yaml`, `cluster.yml`, `NAME.cluster.yaml` or `NAME.cluster.yml`;
hidden directories (`.git`, `.gitlab`, ...) are skipped. The cluster name
comes from `name:` inside the file, and each cluster may be described once.

```
clusters/
  main/cluster.yaml
  reports.cluster.yaml
```

Start from what is stored: `pgforge export -cluster main -o clusters/main/cluster.yaml`.
Secrets are never in the spec; they stay in the controller.

## Plan on a merge request

```sh
pgforge gitops plan -dir . -format markdown -o plan.md -detailed-exitcode
```

The controller plans every file against the stored desired state (nothing is
stored) and the CLI renders it:

- per cluster: `new`, `changed`, `unchanged`, `blocked` (validation or the
  parameter plan refuses it) or `invalid` (cannot be parsed, or two files name
  the same cluster), with the base version the plan was made against;
- blockers and warnings, the parameter changes with their apply mode
  (reload, restart, ...) and whether a rolling restart follows, whether the
  rollout will wait for a second approver (`danger: four-eyes` parameters),
  the rendered files that change and how each is rolled out, and the
  desired-state diff;
- stored clusters that no file describes. GitOps never deletes a cluster.

Formats: `text` (default), `markdown` and `json`. With `-detailed-exitcode` the
command exits 0 when nothing changes, 2 when clusters would change and 1 on
errors or blocked files, so a pipeline can fail a merge request that cannot
be applied.

The CI job needs a token with the `read` permission (a `viewer` user):
`pgforge me token name=gitops-plan days:=365` while signed in as that user.

GitLab CI example (the runner reaches the controller; no internet needed):

```yaml
pgforge-plan:
  stage: test
  rules:
    - if: $CI_PIPELINE_SOURCE == "merge_request_event"
      changes: ["**/cluster.yaml", "**/cluster.yml", "**/*.cluster.yaml", "**/*.cluster.yml"]
  script:
    - pgforge gitops plan -dir . -source "MR !$CI_MERGE_REQUEST_IID ($CI_COMMIT_SHORT_SHA)" -format markdown -o plan.md -detailed-exitcode || test $? -eq 2
    - >
      curl --fail -sS -X POST -H "PRIVATE-TOKEN: $GITLAB_NOTE_TOKEN"
      --data-urlencode "body@plan.md"
      "$CI_API_V4_URL/projects/$CI_PROJECT_ID/merge_requests/$CI_MERGE_REQUEST_IID/notes"
  variables:
    PGFORGE_SERVER: https://pgforge.example.internal:8443
    # PGFORGE_TOKEN and PGFORGE_CACERT come from masked CI/CD variables.
```

Gitea / Forgejo Actions work the same way: run the plan, then post `plan.md`
to `/api/v1/repos/{owner}/{repo}/issues/{index}/comments`.

## Apply after the merge

```sh
pgforge gitops apply -dir . -reason "MR !12: raise work_mem on reports"
```

Apply plans again and refuses the whole run if any file is blocked or
invalid. For every new or changed cluster it stores the spec as a new version
with `If-Match` set to the version it planned against (a change made in the
panel in between is refused with 409, so nothing is overwritten), then rolls
that version out like `pgforge apply` and follows the job. Rollouts that need
a second approver are left waiting in the panel under Approvals.

- `-cluster a,b` applies only those clusters.
- `-store-only` stores the versions and leaves the rollout to a person.
- `-no-follow` starts the rollouts without waiting for them.

The reason in the audit log is `gitops <source>: <reason>`. The token needs
`config.edit` and `config.apply` (a `dba` user).

## Controller poller

The controller can watch a repository on its own disk instead, for sites
where the CI runners cannot reach the controller. Keep a mirror there (a bare
repository the git server pushes to, or a checkout updated by a cron job);
the controller only runs `git log`, `git ls-tree` and `git cat-file` on it
and never fetches.

```sh
pgforge serve ... -gitops-repo /app/pgforge/gitops.git -gitops-ref main -gitops-interval 1m [-gitops-store]
```

- Plan mode (default): every check plans the commit at the ref. The plan is at
  `GET /api/v1/gitops` (`pgforge gitops status`), and each new commit is
  recorded in the audit log as `gitops.plan`.
- Store mode (`-gitops-store`): a new commit whose whole plan is clean is
  stored, cluster by cluster, as user `gitops` with the reason
  `gitops <commit>: <subject>`. A commit with any blocked or invalid file
  stores nothing. Rollouts stay a person's step (`pgforge apply`, the panel).
  A file is stored once: when somebody changes the cluster in the panel later,
  a restart of the controller or a commit about other files does not take that
  back. The cluster is then listed under `kept` in `pgforge gitops status` until
  its file changes in git.
- `POST /api/v1/gitops/poll` (`pgforge gitops poll`, `config.edit`) checks now.
- `/metrics` exposes `pgforge_gitops_error`, `pgforge_gitops_pending_clusters`
  and `pgforge_gitops_checked_timestamp_seconds`.
