.PHONY: setup build assembly test test-cluster bench run run-local fmt fmt-check lint fix check publish clean

# Resolve dependencies and compile everything in parallel.
setup:
	npm ci
	./mill -j 0 __.compile

# Build the local jar (Spark bundled) for `java -jar` / local[*] runs.
build:
	./mill amalgam.assembly

# Build the cluster jar (Spark provided) for spark-submit.
assembly:
	./mill cluster.assembly

# Run the test suite in parallel. Offline by construction: FixtureSnapshotProvider
# throws on any non-local path, so no test can download anything.
test:
	uv run --with pyyaml --with pyarrow python -m unittest discover -s scripts -p 'test_publish*_hf.py'
	./mill -j 0 amalgam.test

# Start the local Spark master+worker, wait for registration, run ClusterSuite
# against spark://127.0.0.1:7077, then stop what we started (trap-guarded).
test-cluster:
	./scripts/test-cluster.sh

# Run the benchmark harness on the fixed small slice.
bench:
	./mill amalgam.run bench --out bench/history

# Run the pipeline locally: make run ARGS="run --babel <dir> --out out/"
run:
	./mill amalgam.run $(ARGS)

# Format all Scala sources.
fmt:
	./mill __.reformat
	npm run format:yaml

# Check formatting without changing files.
fmt-check:
	./mill __.checkFormat
	npm run check:yaml

# Lint: scalafix rules (.scalafix.conf) in check mode, then format check.
# Fails on any rule violation or unformatted file; changes nothing.
lint:
	./mill -j 0 __.fix --check
	./mill __.checkFormat
	npm run check:yaml
	uv run --with yamllint==1.38.0 yamllint --strict --config-file .yamllint.yaml .prettierrc.yaml .yamllint.yaml config test/resources/config

# Apply scalafix rewrites, then reformat.
fix:
	./mill -j 0 __.fix
	./mill __.reformat
	npm run format:yaml

# Full local quality gate: lint (scalafix + scalafmt) then the offline suite.
check: lint test

# Publish a finished run to the public HF dataset (token from $HF_TOKEN):
#   make publish OUT=out/fullrun-2026jul22
publish:
	./scripts/publish-hf.sh $(OUT)

# Remove all build outputs.
clean:
	./mill clean
