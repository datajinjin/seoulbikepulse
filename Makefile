.PHONY: up up-streaming down test dbt-run dbt-test reconcile report

up:
	docker compose up -d postgres airflow-init airflow-webserver airflow-scheduler

up-streaming:
	docker compose --profile streaming up -d

down:
	docker compose down -v

test:
	pytest tests/ -v

dbt-run:
	cd dbt/seoulbikepulse && dbt run

dbt-test:
	cd dbt/seoulbikepulse && dbt test

report:
	python3 monitoring/pipeline_report.py

demo:      ## 로컬 python만으로 하루치 데이터 재현 (docker 불필요)
	python3 ingestion/build_fixture.py
	python3 ingestion/build_station_master.py
	python3 ingestion/collect_snapshot.py --date 2026-09-01 --hour 8 --out-dir ./data/raw
	python3 ingestion/load_raw.py --date 2026-09-01 --hour 8
	python3 ingestion/load_station_master.py
	cd dbt/seoulbikepulse && dbt run && dbt test
	python3 monitoring/pipeline_report.py

demo-self-healing:  ## 결측 자동 감지 + 자동 복구 시나리오 재현
	python3 ingestion/collect_snapshot.py --date 2026-09-05 --hour 9 --out-dir ./data/raw
	python3 ingestion/load_raw.py --date 2026-09-05 --hour 9
	python3 ingestion/collect_snapshot.py --date 2026-09-05 --hour 11 --out-dir ./data/raw
	python3 ingestion/load_raw.py --date 2026-09-05 --hour 11
	@echo "--- 10시가 결측된 상태 (API 장애 시뮬레이션) ---"
	python3 data_quality/freshness_check.py --date 2026-09-05 || true
	@echo "--- 자동 복구 실행 ---"
	python3 data_quality/auto_recover.py --date 2026-09-05
	@echo "--- 재검증 ---"
	python3 data_quality/freshness_check.py --date 2026-09-05
