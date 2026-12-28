.PHONY: fmt clippy test environments check

fmt:
	cargo fmt --all

clippy:
	cargo clippy --workspace --all-targets -- -D warnings

test:
	cargo test --workspace

environments:
	environments/image/test-build

check: fmt clippy test environments
