## Working principles

- Make the smallest coherent change that fully solves the request.
- Refactor overlapping code only when it materially simplifies or secures the requested implementation. Report other opportunities instead of expanding scope.
- Preserve unrelated working-tree changes. Do not add marker comments to identify user edits. If required edits overlap user changes, preserve their intent and report the overlap.
- Prefer simple, direct implementations


## Git and pull requests

- Github app is not installed for this repository. Use the authenticated Github CLI instead.
- Read-only inspection does not require a branch. Before implementation, inspect the branch and working tree; if on `main`, create a feature branch before editing unless directed otherwise.
- Do not force-push, commit generated build output, or include unrelated changes.
- Do not commit, push, open a pull request, or merge unless requested.
- Review the final diff for unrelated and accidentally generated changes.
- If `gh` cannot access credentials in the sandbox, retry through the environment's approved escalation mechanism.
- Use GitHub CLI for repository and PR operations. Open draft PRs unless explicitly told otherwise.
- PR descriptions must cover implementation, checks, manual verification, risks, known limitations, and preserved user edits.
- Never merge without explicit approval. When asked to merge, leave a concise findings comment and clean up the local and remote feature branch afterward.

## Model delegation

The primary agent should normally use GPT-5.6 Sol for planning,
coordination, and final review.

### Astra

Use GPT-6 Astra only as an advisor when a task involves a genuinely
difficult decision, such as:

- architecture
- security boundaries
- authentication / authorization
- concurrency or consistency
- database migrations
- difficult framework tradeoffs
- unclear root causes after normal investigation

When delegating to Astra:

- give it a narrowly scoped question;
- provide relevant findings instead of asking it to rediscover the repo;
- prefer read-only investigation;
- ask for alternatives, risks, and a recommendation;
- do not ask it to implement the feature.

The parent Sol agent owns the final decision.

### Luna

Prefer GPT-5.6 Luna Max for:

- implementation from an established plan
- repetitive edits
- straightforward refactors
- test creation
- fixing well-defined review findings
- routine debugging

Escalate from Luna to Sol/Astra only when necessary.
