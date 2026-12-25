#!/usr/bin/env bash
# Publish the working tree to the in-cluster Gitea through a separate Git dir (.gitops-mirror); this repo is untouched.
#   usage: gitops-push.sh ["message"]
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
require git kubectl

MESSAGE="${1:-snapshot $(date -u +%Y-%m-%dT%H:%M:%SZ)}"
export GIT_DIR="${REPO_ROOT}/.gitops-mirror"
export GIT_WORK_TREE="${REPO_ROOT}"

if [ ! -d "${GIT_DIR}" ]; then
  git init -q -b main
fi
# Files are LF in the working tree; keep them byte-for-byte (and silence Git for Windows' CRLF warnings).
git config core.autocrlf false
git config core.safecrlf false

# Vendored chart dependencies must be current, because Argo CD only builds the top chart's.
for chart in "${REPO_ROOT}"/helm/charts/*/; do
  name="$(basename "${chart}")"
  [ "${name}" = "lakehouse-lib" ] && continue
  (cd "${chart}" && helm dependency build >/dev/null) || { echo "helm dependency build failed in ${name}" >&2; exit 1; }
done

# Argo CD reads only helm/ and gitops/. The whole tree (docs images above all) made the first push to EKS take 55 minutes.
git rm -r -q --cached --ignore-unmatch . >/dev/null
git add -A -- helm gitops
# Account-specific values are git-ignored here but must reach the cluster's Git (never the local Gitea: the mirror is shared).
if ! is_kind; then
  git add -f "helm/values/generated/${GITOPS_ENV}.yaml" gitops/operators/*/"generated-${GITOPS_ENV}.yaml"
fi
if git diff --cached --quiet && git rev-parse -q --verify HEAD >/dev/null; then
  echo "GitOps: no changes since the last snapshot ($(git rev-parse --short HEAD))"
else
  git -c user.name="gitops-snapshot" -c user.email="gitops@lakehouse.local" commit -q -m "${MESSAGE}"
  echo "GitOps: snapshot $(git rev-parse --short HEAD) - ${MESSAGE}"
fi

trap stop_forwards EXIT
fwd gitops svc/gitea-http 3300:3000
for _ in $(seq 1 20); do
  curl -s -o /dev/null "http://localhost:3300/api/healthz" && break
  sleep 1
done
# One parentless commit (dated like HEAD, so the same snapshot gives the same id): a new Gitea gets one tree, not the history.
ROOT="$(GIT_AUTHOR_DATE="$(git log -1 --format=%aI)" GIT_COMMITTER_DATE="$(git log -1 --format=%cI)" \
  git -c user.name="gitops-snapshot" -c user.email="gitops@lakehouse.local" commit-tree "HEAD^{tree}" -m "$(git log -1 --format=%s)")"
git push -q --force "http://${GITEA_USER}:$(gitea_password)@localhost:3300/${GITEA_REPO}.git" "${ROOT}:refs/heads/main"
echo "GitOps: pushed ${ROOT:0:7} to gitea ${GITEA_REPO} (main). Argo CD picks it up within about a minute;"
echo "        to sync now: kubectl -n argocd annotate application ${GITOPS_APP} argocd.argoproj.io/refresh=hard --overwrite"
