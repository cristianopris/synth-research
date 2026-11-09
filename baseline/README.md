# Baseline

This is the functional and performance starting implementation for experiment 1.
The canonical specification is in `spec/specification.txt`, with the API contract
in `spec/openapi.json`. Runtime copies of these two files are under `code/`,
where the build and tools read them.

`code/` contains the implementation, migrations, tests, fixture and benchmark
generator, configuration, and build/startup scripts. Tests stay in `code/tests/`
so Docker build contexts and existing relative paths remain valid.

Run from `code/`. Docker and Compose are required. `make start FIXTURE=smoke`
initialises a fresh runtime; `make preflight PROFILE=laptop-v4-quick` checks the
benchmark environment. Inspect `Makefile` before running expensive measurements.
The default project namespace is `synth-public-baseline`.

