# Makefile for Fintech ETL Pipeline

# Variables
PYTHON := python3
PIP := pip3
DOCKER := docker
DOCKER_COMPOSE := docker-compose

# Default target
.PHONY: help
help:
	@echo "Fintech ETL Pipeline - Development Commands"
	@echo ""
	@echo "Usage:"
	@echo "  make setup              Install dependencies"
	@echo "  make test               Run all tests"
	@echo "  make test-unit          Run unit tests"
	@echo "  make test-integration   Run integration tests"
	@echo "  make test-performance   Run performance tests"
	@echo "  make coverage           Run tests with coverage report"
	@echo "  make lint               Run code linting"
	@echo "  make format             Format code with black"
	@echo "  make dashboard          Start Streamlit dashboard"
	@echo "  make dev                Start development environment"
	@echo "  make build              Build Docker images"
	@echo "  make build-test         Build test Docker image"
	@echo "  make test-docker        Run tests in Docker"
	@echo "  make up                 Start all services"
	@echo "  make down               Stop all services"
	@echo "  make clean              Clean up temporary files"

# Setup and installation
.PHONY: setup
setup:
	$(PYTHON) -m venv venv
	. venv/bin/activate && $(PIP) install --upgrade pip
	. venv/bin/activate && $(PIP) install -r requirements.txt

# Testing
.PHONY: test
test:
	$(PYTHON) run_all_tests.py

.PHONY: test-unit
test-unit:
	$(PYTHON) -m unittest tests.test_transaction_consumer tests.test_transaction_generator tests.test_data_quality tests.test_shared_utils -v

.PHONY: test-integration
test-integration:
	$(PYTHON) -m unittest tests.test_integration -v

.PHONY: test-performance
test-performance:
	$(PYTHON) -m unittest tests.test_performance -v

.PHONY: coverage
coverage:
	$(PYTHON) -m pytest tests/ --cov=. --cov-report=html --cov-report=term-missing

# Docker testing
.PHONY: build-test
build-test:
	$(DOCKER) build -f Dockerfile.test -t fintech-etl-test .

.PHONY: test-docker
test-docker: build-test
	$(DOCKER) run --rm fintech-etl-test

# Code quality
.PHONY: lint
lint:
	$(PYTHON) -m flake8 .

.PHONY: format
format:
	$(PYTHON) -m black .

# Development
.PHONY: dashboard
dashboard:
	$(PYTHON) -m streamlit run dashboard/app.py

.PHONY: dev
dev:
	$(DOCKER_COMPOSE) -f docker-compose.dev.yml up

.PHONY: build
build:
	$(DOCKER) build -t fintech-etl .

.PHONY: up
up:
	$(DOCKER_COMPOSE) -f docker-compose.dev.yml up -d

.PHONY: down
down:
	$(DOCKER_COMPOSE) -f docker-compose.dev.yml down

.PHONY: clean
clean:
	rm -rf .pytest_cache
	rm -rf .coverage
	rm -rf htmlcov
	rm -rf __pycache__
	rm -rf */__pycache__
	find . -type f -name "*.pyc" -delete