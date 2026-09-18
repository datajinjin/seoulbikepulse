"""
fixtures/bikeList_sample_response.json 생성기.

네트워크가 제한된 환경에서도 파이프라인을 검증할 수 있도록,
실제 API 응답과 동일한 envelope(rentBikeStatus.RESULT/row)을 갖는 fixture를
생성한다. 대여소 이름/좌표는 실제 서울 자치구 명칭을 기반으로 구성했다.

docs/api_spec.md에 정리된 '실제로 발생 가능한 데이터 품질 문제'를 각각
최소 1건 이상 포함하도록 의도적으로 주입한다.
"""
import json
import random
from pathlib import Path

random.seed(11)

DISTRICTS = [
    ("마포구", 37.5563, 126.9086), ("영등포구", 37.5264, 126.8963),
    ("강남구", 37.4979, 127.0276), ("송파구", 37.5145, 127.1058),
    ("성동구", 37.5633, 127.0367), ("종로구", 37.5729, 126.9794),
    ("서대문구", 37.5791, 126.9368), ("용산구", 37.5326, 126.9905),
]
LANDMARKS = ["역 1번출구", "주민센터 앞", "공원 입구", "사거리", "초등학교 앞", "아파트 정문", "시장 입구", "도서관 앞"]


def make_station(idx: int) -> dict:
    district, base_lat, base_lon = random.choice(DISTRICTS)
    name = f"{idx}. {district} {random.choice(LANDMARKS)}"
    rack_total = random.choice([10, 15, 20, 25, 30])
    parking = random.randint(0, rack_total)
    shared = round(parking / rack_total * 100, 1) if rack_total else 0.0

    return {
        "stationId": f"ST-{idx}",
        "stationName": name,
        "stationLatitude": round(base_lat + random.uniform(-0.02, 0.02), 6),
        "stationLongitude": round(base_lon + random.uniform(-0.02, 0.02), 6),
        "rackTotCnt": str(rack_total),      # 실제 API는 숫자를 문자열로 내려주는 경우가 많다 (타입 캐스팅 필요성의 근거)
        "parkingBikeTotCnt": str(parking),
        "shared": str(shared),
    }


def main():
    n_stations = 300
    stations = [make_station(i) for i in range(1, n_stations + 1)]

    # --- 실제로 발생 가능한 데이터 품질 문제를 의도적으로 주입 ---

    # 1) 거치율 오류: parkingBikeTotCnt > rackTotCnt
    stations[10]["parkingBikeTotCnt"] = str(int(stations[10]["rackTotCnt"]) + 7)

    # 2) 음수 값 (상류 시스템 버그)
    stations[25]["parkingBikeTotCnt"] = "-3"

    # 3) 좌표 누락 (신규 개설 대여소)
    stations[40]["stationLatitude"] = "0"
    stations[40]["stationLongitude"] = "0"

    # 4) 페이지네이션 중복 (동일 stationId가 리스트에 2번 등장)
    dup = dict(stations[60])
    stations.append(dup)

    # 5) 완전히 빈 문자열 값 (파싱 실패 유발 가능한 케이스)
    stations[80]["rackTotCnt"] = ""

    body = {
        "rentBikeStatus": {
            "list_total_count": len(stations),
            "RESULT": {"CODE": "INFO-000", "MESSAGE": "정상 처리되었습니다"},
            "row": stations,
        }
    }

    out_path = Path(__file__).resolve().parent / "fixtures" / "bikeList_sample_response.json"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with out_path.open("w", encoding="utf-8") as f:
        json.dump(body, f, ensure_ascii=False, indent=2)
    print(f"[build_fixture] {len(stations)} stations (5 intentional anomalies injected) -> {out_path}")


if __name__ == "__main__":
    main()
