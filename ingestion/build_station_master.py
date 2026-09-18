"""
대여소 마스터 정보(station master data) 생성기.

실시간 재고 스냅샷(bikeList API)과는 별개로, 서울시는 대여소의 '정적 속성'
(주소, 자치구, 정원, 개소일 등)을 다루는 별도 데이터셋도 제공한다
("서울시 공공자전거 따릉이 대여소 정보" — data.seoul.go.kr 별도 API/파일).

이 마스터 정보는 실시간 재고와 달리 자주 바뀌지 않지만, 다음과 같은
실제 비즈니스 이벤트가 발생할 때 변경된다:
    - 서울시가 대여소를 증설(capacity 증가)
    - 대여소가 폐쇄됨(closed_at 기록)
    - 자치구 관할이 재조정됨(드묾)

이런 변경 이력을 추적해야 하는 이유는 명확하다: 실시간 재고 스냅샷을
과거 시점의 '그 당시 정원' 기준으로 정확히 해석하려면, 정원이 언제
얼마였는지 알아야 한다. 이것이 SCD Type 2를 마스터 데이터에
적용하는 정당한 이유이며, 재고 수치 자체를 SCD2로 다루는 것보다
훨씬 자연스럽다 (재고는 매 순간 바뀌는 값이지 '차원 속성'이 아니다).
"""
import json
import random
from pathlib import Path

random.seed(21)

DISTRICTS = ["마포구", "영등포구", "강남구", "송파구", "성동구", "종로구", "서대문구", "용산구"]


def build_master(n_stations: int = 300) -> list[dict]:
    stations = []
    for i in range(1, n_stations + 1):
        stations.append({
            "station_id": f"ST-{i}",
            "district": random.choice(DISTRICTS),
            "capacity": random.choice([10, 15, 20, 25, 30]),
            "opened_at": f"202{random.randint(0, 5)}-{random.randint(1,12):02d}-01",
            "closed_at": None,
            "effective_date": "2026-08-01",  # 이 스냅샷이 언제부터 유효한지
        })
    return stations


def apply_events(stations: list[dict]) -> list[dict]:
    """실제로 발생할 법한 마스터 데이터 변경 이벤트를 주입한다."""
    events = list(stations)  # 초기 상태(2026-08-01 기준)

    # 이벤트 1: ST-5 대여소 증설 (2026-09-03부터 정원 20 -> 30)
    st5 = next(s for s in stations if s["station_id"] == "ST-5")
    events.append({**st5, "capacity": 30, "effective_date": "2026-09-03"})

    # 이벤트 2: ST-120 대여소 폐쇄 (2026-09-02부터 운영 종료)
    st120 = next(s for s in stations if s["station_id"] == "ST-120")
    events.append({**st120, "closed_at": "2026-09-02", "effective_date": "2026-09-02"})

    # 이벤트 3: ST-200 대여소 관할 자치구 재조정 (행정구역 개편, 2026-09-01)
    st200 = next(s for s in stations if s["station_id"] == "ST-200")
    new_district = "성동구" if st200["district"] != "성동구" else "종로구"
    events.append({**st200, "district": new_district, "effective_date": "2026-09-01"})

    return events


def main():
    stations = build_master()
    events = apply_events(stations)

    out_path = Path(__file__).resolve().parent / "fixtures" / "station_master.jsonl"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with out_path.open("w", encoding="utf-8") as f:
        for row in events:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")
    print(f"[build_station_master] {len(events)} rows (base {len(stations)} + 3 이력 이벤트) -> {out_path}")


if __name__ == "__main__":
    main()
