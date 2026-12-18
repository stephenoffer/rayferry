# Development

```bash
git clone https://github.com/stephenoffer/rayferry && cd rayferry
uv venv && uv pip install -e ".[all,test]" ruff pyright
.venv/bin/ruff check rayferry tests benchmarks examples
.venv/bin/pyright
.venv/bin/python -m pytest
```

Plain `pytest` runs the unit tests. The other suites are run by path.

| Suite | What it covers | Where it runs |
|---|---|---|
| `tests/unit` | Cost model, control rule on simulated hardware, packing, listing, planning and the benchmark scripts | CI |
| `tests/e2e` | Copies between local directories with a real Ray | CI |
| `tests/contract` | One suite against every store that is configured | CI, against moto, Azurite, fake-gcs-server and SFTP |
| `tests/s3`, `tests/gcs` | Behavior that only real S3 and Google Cloud Storage show | By hand |

Point the contract suite at a store with environment variables. It writes under the prefix you give
it.

```bash
RAYFERRY_TEST_S3=s3://my-bucket/rayferry-tests .venv/bin/python -m pytest tests/contract tests/s3
```

The others are `RAYFERRY_TEST_GCS`, `RAYFERRY_TEST_AZURE` and `RAYFERRY_TEST_SFTP`.
[`ci.yml`](../.github/workflows/ci.yml) shows how each is set. The SFTP server's key has to be in your
`known_hosts`.

Add `-rs` to see what was skipped, and why: a store that is not configured, something it cannot do,
or something only its local stand-in cannot do. In CI that last group is GCS's multipart uploads and
its checks of a file's version, so test those on a real bucket.

CI also runs the unit and end-to-end tests with the oldest versions that `pyproject.toml` allows.
Raise a minimum there when the code starts to need a newer one.

Larger copies have also been run end to end on AWS, Google Cloud and Kubernetes, each one compared
with a CRC32C manifest of its source. [Benchmarks](benchmarks.md) explains how to repeat the
measurements.
