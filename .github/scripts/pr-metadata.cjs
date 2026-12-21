// Fork runs can have no linked PR. Resolve from GitHub's open PRs, never a PR artifact.
async function resolvePullRequest({ github, context, core }) {
  const run = context.payload.workflow_run;
  const source = run?.head_repository;
  const owner = source?.owner?.login;
  const sha = /^[0-9a-f]{40}$/;
  if (
    run?.event !== "pull_request" ||
    run.path !== ".github/workflows/pr-metadata.yml" ||
    !Number.isSafeInteger(source?.id) ||
    source.id <= 0 ||
    !owner ||
    !source.full_name?.startsWith(`${owner}/`) ||
    !process.env.GITHUB_REPOSITORY ||
    !run.head_branch ||
    !sha.test(run.head_sha) ||
    !Array.isArray(run.pull_requests)
  ) {
    core.info("Missing or unexpected PR metadata signal. Skipping.");
    return;
  }

  const matches = (pr) =>
    pr.state === "open" &&
    Number.isSafeInteger(pr.number) &&
    pr.number > 0 &&
    pr.user?.login &&
    pr.base?.repo?.full_name === process.env.GITHUB_REPOSITORY &&
    sha.test(pr.base.sha) &&
    pr.head?.repo?.id === source.id &&
    pr.head.repo.full_name === source.full_name &&
    pr.head.ref === run.head_branch &&
    pr.head.sha === run.head_sha;

  const open = await github.paginate(github.rest.pulls.list, {
    ...context.repo,
    state: "open",
    head: `${owner}:${run.head_branch}`,
    per_page: 100,
  });
  const matching = open.filter(matches);
  const [pr] = matching;
  const linked = run.pull_requests;
  if (
    matching.length !== 1 ||
    linked.length > 1 ||
    (linked.length && linked[0]?.number !== pr.number)
  ) {
    core.info("No unique open PR matching this run and its linked PR. Skipping.");
    return;
  }
  return pr;
}

async function isCurrent({ github, context, core }) {
  const number = Number(process.env.PR_NUMBER);
  const pr = await resolvePullRequest({ github, context, core });
  if (!pr || pr.number !== number) {
    core.info("PR no longer matches the resolved number. Skipping.");
    return false;
  }

  const { data: current } = await github.rest.pulls.get({
    ...context.repo,
    pull_number: number,
  });
  if (
    current.state !== "open" ||
    current.number !== number ||
    current.base.repo?.full_name !== pr.base.repo.full_name ||
    current.base.sha !== process.env.BASE_SHA ||
    current.head.repo?.id !== pr.head.repo.id ||
    current.head.repo.full_name !== pr.head.repo.full_name ||
    current.head.ref !== pr.head.ref ||
    current.head.sha !== pr.head.sha ||
    current.head.sha !== process.env.HEAD_SHA ||
    (process.env.PR_USER && current.user.login !== process.env.PR_USER)
  ) {
    core.info("PR changed since resolution. Skipping.");
    return false;
  }
  return true;
}

module.exports = { resolvePullRequest, isCurrent };
