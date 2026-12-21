### Debugging & Development

Use mcp inspector to call mcp tools (postman counterpart for mcp servers)

Run mcp inspector
`npx @modelcontextprotocol/inspector`

Use these values in the UI to start + connect to the mcp server
```
Transport Type:STDIO
Command: uv
Arguments: `run --with mcp[cli] mcp run src/main.py`

```

### Backend API Reference
For developers working with RAG-related tools, refer to the backend API service at:
https://github.com/rudderlabs/profiles-mcp-service


### Run tests

Run `uv run pytest -v`

### Releases

Use Conventional Commit titles when squash-merging changes into `main`. Release
Please opens or updates a `chore: release X.Y.Z` pull request with the changelog
and matching versions in `pyproject.toml`, `uv.lock`, and the release manifest.
The release history starts from the existing `v1.4.0` GitHub release.

Review the version and changelog, then merge the release pull request after
normal review and CI. Release Please creates the `vX.Y.Z` tag and GitHub release
from that merge. Do not tag manually. This workflow does not publish to PyPI or
update consumers that pin a tag.
