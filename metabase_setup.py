"""
metabase_setup.py
Metabase API를 통해 ClickHouse DB 연결을 자동 설정
docker compose up 후 수동 설정 없이 바로 사용 가능하게 함
"""

import os
import time
import requests

MB_URL  = os.getenv("METABASE_URL", "http://metabase:3000")
MB_USER = os.getenv("MB_ADMIN_EMAIL", "admin@example.com")
MB_PASS = os.getenv("MB_ADMIN_PASSWORD", "adminpassword1!")

CH_HOST = os.getenv("CH_HOST", "clickhouse")
CH_PORT = int(os.getenv("CH_PORT", 8123))
CH_DB   = os.getenv("CH_DB",   "eventdb")
CH_USER = os.getenv("CH_USER", "default")
CH_PASS = os.getenv("CH_PASSWORD", "")


def wait_for_metabase(max_wait: int = 120) -> None:
    """Metabase가 준비될 때까지 대기"""
    print("[SETUP] Metabase 기동 대기 중...")
    for i in range(max_wait):
        try:
            r = requests.get(f"{MB_URL}/api/health", timeout=3)
            if r.status_code == 200 and r.json().get("status") == "ok":
                print(f"[SETUP] Metabase 준비 완료 ({i}초)")
                return
        except Exception:
            pass
        time.sleep(1)
    raise RuntimeError("Metabase 기동 타임아웃")


def get_token() -> str:
    """관리자 토큰 발급"""
    # 초기 설정이 완료될 때까지 재시도
    for _ in range(30):
        try:
            r = requests.post(
                f"{MB_URL}/api/session",
                json={"username": MB_USER, "password": MB_PASS},
                timeout=5,
            )
            if r.status_code == 200:
                token = r.json()["id"]
                print("[SETUP] 관리자 로그인 성공")
                return token
        except Exception:
            pass
        time.sleep(3)
    raise RuntimeError("Metabase 로그인 실패")


def add_clickhouse_db(token: str) -> int:
    """ClickHouse 데이터베이스 연결 추가"""
    headers = {"X-Metabase-Session": token}

    # 이미 등록됐는지 확인
    dbs = requests.get(f"{MB_URL}/api/database", headers=headers).json()
    for db in dbs.get("data", []):
        if db.get("name") == "EventDB (ClickHouse)":
            print(f"[SETUP] DB 이미 등록됨 (id={db['id']})")
            return db["id"]

    payload = {
        "name":    "EventDB (ClickHouse)",
        "engine":  "clickhouse",
        "details": {
            "host":     CH_HOST,
            "port":     CH_PORT,
            "dbname":   CH_DB,
            "user":     CH_USER,
            "password": CH_PASS,
            "ssl":      False,
        },
    }
    r = requests.post(f"{MB_URL}/api/database", headers=headers, json=payload)
    if r.status_code in (200, 201):
        db_id = r.json()["id"]
        print(f"[SETUP] ClickHouse DB 연결 완료 (id={db_id})")
        return db_id
    else:
        print(f"[SETUP] DB 등록 실패: {r.status_code} {r.text}")
        return -1


def main():
    wait_for_metabase()
    time.sleep(5)  # 초기화 여유 시간

    token = get_token()
    db_id = add_clickhouse_db(token)

    if db_id > 0:
        print(f"[SETUP] 완료! Metabase: {MB_URL}")
        print(f"        로그인: {MB_USER} / {MB_PASS}")
        print(f"        DB id: {db_id}")
    else:
        print("[SETUP] DB 자동 등록 실패 — Metabase UI에서 수동으로 추가하세요")


if __name__ == "__main__":
    main()
