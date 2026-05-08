.PHONY: install lint test run generate clean

install:
	pip install -r requirements.txt

lint:
	flake8 src/ tests/ --max-line-length 100 --ignore E501,W503

test:
	pytest tests/ -v --tb=short

generate:
	python -m src.generate_sample_data

run: generate
	python -m src.pipeline

clean:
	rm -rf output/ data/sample_broadcasts.csv
	find . -type d -name __pycache__ -exec rm -rf {} +
	find . -type d -name .pytest_cache -exec rm -rf {} +
