.PHONY: install up down generate run demo test test-pg report reset

PG_TEST_URL ?= postgresql://telecom:telecom@127.0.0.1:55432/telecom_test

install:
	python -m pip install -r requirements.txt

up:
	docker compose up -d --wait

down:
	docker compose down

generate:
	python -m telecom_etl generate

run:
	python -m telecom_etl run

demo: reset generate
	python -m telecom_etl run --until-batch 1
	python -m telecom_etl run --until-batch 2
	python -m telecom_etl run
	python -m telecom_etl run

test:
	python -m pytest

test-pg:
	TELECOM_TEST_PG_URL=$(PG_TEST_URL) python -m pytest

report:
	python -m telecom_etl report

reset:
	python -m telecom_etl reset --yes
