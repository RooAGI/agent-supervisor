# How to release

A version is released by pushing its tag.

1. On a branch, bump every version (the crate, the Python and Node packages,
   the lockfiles' own packages, and the versions named in the docs) and add
   `docs/releases/MAJOR.MINOR.PATCH.md`. Merge it into `main` with a pull
   request.
2. Tag the merge commit on `main` and push the tag:

   ```sh
   git tag -a v0.3.6 -m "Agent Supervisor v0.3.6" <merge-commit>
   git push origin v0.3.6
   ```

The tag starts the Release workflow (`.github/workflows/publish-python.yml`).
It refuses a tag without release notes, builds and tests the Python wheels on
Linux, macOS and Windows, publishes them to PyPI, and then creates the GitHub
Release "Agent Supervisor MAJOR.MINOR.PATCH" with the release notes as its
text. If any step fails, no GitHub Release is created; fix the cause and rerun
the workflow, or run it by hand with the tag as `release_tag`. Files PyPI
already has are skipped, so a rerun is safe.
