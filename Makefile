.PHONY: test demo check
test:
	python3 -m unittest -v
demo:
	python3 -m sre demo
check:
	ruff check sre tests
	ruff format --check sre tests
