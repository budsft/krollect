## Working principles

- Prefer simple, direct implementations


## Git and pull requests

- Read-only inspection does not require a branch. Before implementation, inspect the branch and working tree; if on `main`, create a feature branch before editing unless directed otherwise.
- Do not force-push, commit generated build output, or include unrelated changes.
- Do not commit, push, open a pull request, or merge unless requested.
- Review the final diff for unrelated and accidentally generated changes.
- PR descriptions must cover implementation, checks, manual verification, risks, known limitations, and preserved user edits.
- Never merge without explicit approval. When asked to merge, leave a concise findings comment and clean up the local and remote feature branch afterward.
