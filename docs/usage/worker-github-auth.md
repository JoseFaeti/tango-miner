# Worker GitHub authentication

[Development](development.md)

## Contents

- [Preflight](#preflight)
- [Publishing](#publishing)
- [Verify the pull request head](#verify-the-pull-request-head)
- [Troubleshooting](#troubleshooting)

## Preflight

Run these checks in the worker worktree before publishing. The examples use a
POSIX shell (Git Bash on Windows), Git, and the GitHub CLI (`gh`). Replace the
repository and branch placeholders with the intended push destination, including
its fork owner if applicable. Never put tokens in URLs, commands, logs, or the
repository. Keep private keys and credentials outside the repository.

```sh
git status --short --branch
git branch --show-current
git rev-parse HEAD
git remote -v
git remote get-url --push origin
gh auth status --hostname github.com
gh api repos/OWNER/REPO --jq '{name: .full_name, push: .permissions.push}'
```

Confirm the branch and destination are intended and that GitHub reports push
permission for the authenticated account. Do not paste remote URLs into reports
if they contain credentials; remove any embedded credentials from configuration
through the appropriate secure process. `gh auth status` checks CLI authentication,
not Git's SSH identity or credential helper. The API permission check is useful
but does not guarantee a push will pass branch protection, organization policy,
token restrictions, or network checks.

For SSH, verify the host and identity with `ssh -T git@github.com`: GitHub
normally prints a successful authentication message and exits with status 1
because it does not offer shell access. Then run `git ls-remote --heads origin`
to test the configured Git transport and read access. Verify that the push URL
shown above is the intended SSH destination; a different push URL or SSH alias
may use a different identity. Check that the key is loaded in the agent and
registered with GitHub if authentication fails. Follow [GitHub's host-key
verification guidance](https://docs.github.com/en/authentication/keeping-your-account-and-data-secure/githubs-ssh-key-fingerprints) before accepting an unfamiliar host key.

For HTTPS, authenticate `gh` using `gh auth login --hostname github.com` and
choose HTTPS, or use an already authenticated account. Use a credential manager
or `gh auth setup-git --hostname github.com` to configure Git's credential helper;
the latter changes Git configuration and should be run deliberately. Verify
read access with `git ls-remote --heads https://github.com/OWNER/REPO.git`.
Authentication and read access do not establish write access. Consult your
organization's SSO and token permission requirements if needed.

## Publishing

Use the verified destination and intended feature branch. For the configured
remote, `git push -u origin BRANCH` uses its push URL, which may differ from
its fetch URL. If SSH is unavailable and HTTPS is authenticated, an explicit
one-time destination avoids changing the remote:

```sh
git push https://github.com/OWNER/REPO.git HEAD:refs/heads/BRANCH
```

Use a credential helper; do not embed a token in the URL. This explicit push
does not set the upstream. Create or update the PR against the intended base,
using the same head repository and branch. A successful push is the definitive
write test for that ref; on rejection, inspect the error and preserve existing
remote commits. Do not force-push to reconcile divergent histories without
explicit authorization.

## Verify the pull request head

After publishing, compare the local branch and commit with the PR metadata:

```sh
git branch --show-current
git rev-parse HEAD
gh pr view PR_NUMBER --repo BASE_OWNER/BASE_REPO --json headRefName,headRefOid,headRepository,headRepositoryOwner
```

Confirm `headRefName` matches the local branch, `headRefOid` matches the full
local commit SHA, and the head repository and owner match the intended push
destination. The base repository can differ from the head for a fork. If any
value differs, stop and inspect the push destination, PR head, and both histories
before making changes; do not assume creating the PR published local commits.
Repeat the comparison after each subsequent push. Allow for a brief API update
delay and retry if a just-pushed SHA has not appeared.

## Troubleshooting

- If `gh` is missing or cannot start, install or repair the GitHub CLI and log in;
  SSH can still be checked independently. Check the executable and environment
  without printing secrets.
- `Permission denied (publickey)` indicates an SSH identity or authorization
  problem. Check the SSH agent, registered key, host alias, and account access.
- If HTTPS prompts fail, inspect credential-helper configuration without exposing
  stored credentials, refresh the login, and check repository access and SSO.
- If network, authentication, or write access remains unavailable, report the
  failing step and sanitized error, branch and local SHA. Do not claim a PR head
  is synchronized until it can be checked; request access or environment repair.
