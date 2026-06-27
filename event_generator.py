"""
이벤트 생성기: 웹 서비스 유저 행동 이벤트를 랜덤 생성 후 ClickHouse에 저장

ClickHouse를 선택한 이유:
- 이벤트 로그는 Write-heavy + 시계열 집계가 핵심 → 컬럼형 DB가 최적
- MergeTree 엔진: 대용량 Append-only 로그에 특화, 압축률 우수
- PostgreSQL 대비 집계 쿼리 속도 10~100배 빠름 (컬럼 단위 스캔)
"""

import random
import time
import uuid
import os
from datetime import datetime, timedelta, timezone

import clickhouse_connect

# ── DB 연결 설정 ──────────────────────────────────────────────
CH_CONFIG = {
    "host":     os.getenv("CH_HOST",     "localhost"),
    "port":     int(os.getenv("CH_PORT", 8123)),
    "username": os.getenv("CH_USER",     "default"),
    "password": os.getenv("CH_PASSWORD", ""),
    "database": os.getenv("CH_DB",       "eventdb"),
}

# ── 이벤트 설계 상수 ──────────────────────────────────────────
# 라이브클래스 강의 플랫폼 특성에 맞는 이벤트 타입
EVENT_TYPES   = ["page_view", "lecture_start", "lecture_complete", "purchase", "error"]
EVENT_WEIGHTS = [0.40,        0.25,            0.15,               0.10,       0.10]

PAGES = [
    "/", "/courses", "/courses/python-basics", "/courses/data-engineering",
    "/courses/machine-learning", "/mypage", "/cart", "/checkout",
]
ERROR_CODES    = [400, 401, 403, 404, 500, 502, 503]
ERROR_MESSAGES = [
    "Bad Request", "Unauthorized", "Forbidden", "Not Found",
    "Internal Server Error", "Bad Gateway", "Service Unavailable",
]
LECTURE_IDS  = [f"LEC-{i:04d}" for i in range(1, 51)]
COURSE_IDS   = [f"CRS-{i:03d}" for i in range(1, 11)]
DEVICE_TYPES = ["desktop", "mobile", "tablet"]
BROWSERS     = ["Chrome", "Safari", "Firefox", "Edge"]


def get_client(max_retries: int = 15, retry_interval: int = 3):
    """ClickHouse 클라이언트 (재시도 포함)"""
    for attempt in range(1, max_retries + 1):
        try:
            client = clickhouse_connect.get_client(**CH_CONFIG)
            client.ping()
            print(f"[DB] ClickHouse 연결 성공 (시도 {attempt}회)")
            return client
        except Exception as e:
            print(f"[DB] 연결 실패 ({attempt}/{max_retries}): {e}")
            if attempt < max_retries:
                time.sleep(retry_interval)
    raise RuntimeError("ClickHouse 연결 최대 재시도 횟수 초과")


def init_schema(client) -> None:
    """DB + 테이블 초기화"""
    client.command("CREATE DATABASE IF NOT EXISTS eventdb")

    # MergeTree: ClickHouse의 기본 스토리지 엔진
    # - ORDER BY (occurred_at, event_type): 시계열 + 타입별 집계 쿼리 최적화
    # - PARTITION BY toYYYYMM: 월 단위 파티셔닝으로 오래된 데이터 삭제/관리 용이
    client.command("""
        CREATE TABLE IF NOT EXISTS eventdb.events (
            event_id       String,
            event_type     LowCardinality(String),
            user_id        String,
            session_id     String,
            occurred_at    DateTime64(3, 'UTC'),
            page           String,
            device_type    LowCardinality(String),
            browser        LowCardinality(String),
            lecture_id     String,
            course_id      String,
            error_code     Nullable(Int16),
            error_message  String,
            duration_sec   Nullable(Int32),
            amount         Nullable(Float64),
            created_at     DateTime64(3, 'UTC') DEFAULT now64()
        )
        ENGINE = MergeTree()
        PARTITION BY toYYYYMM(occurred_at)
        ORDER BY (occurred_at, event_type, user_id)
    """)
    client.command("TRUNCATE TABLE IF EXISTS eventdb.events")
    print("[SCHEMA] 테이블 초기화 완료")


def build_event(occurred_at: datetime) -> list:
    """단일 이벤트를 리스트(행) 형태로 반환"""
    event_type = random.choices(EVENT_TYPES, weights=EVENT_WEIGHTS)[0]
    user_id    = f"USR-{random.randint(1, 200):04d}"
    session_id = f"SES-{uuid.uuid4().hex[:12]}"

    lecture_id    = ""
    course_id     = ""
    error_code    = None
    error_message = ""
    duration_sec  = None
    amount        = None

    if event_type == "lecture_start":
        lecture_id = random.choice(LECTURE_IDS)
        course_id  = random.choice(COURSE_IDS)

    elif event_type == "lecture_complete":
        lecture_id   = random.choice(LECTURE_IDS)
        course_id    = random.choice(COURSE_IDS)
        duration_sec = random.randint(60, 3600)

    elif event_type == "purchase":
        course_id = random.choice(COURSE_IDS)
        amount    = round(random.choice(range(9900, 200000, 100)), 2)

    elif event_type == "error":
        idx           = random.randrange(len(ERROR_CODES))
        error_code    = ERROR_CODES[idx]
        error_message = ERROR_MESSAGES[idx]

    return [
        str(uuid.uuid4()),       # event_id
        event_type,
        user_id,
        session_id,
        occurred_at,
        random.choice(PAGES),
        random.choice(DEVICE_TYPES),
        random.choice(BROWSERS),
        lecture_id,
        course_id,
        error_code,
        error_message,
        duration_sec,
        amount,
    ]


COLUMNS = [
    "event_id", "event_type", "user_id", "session_id", "occurred_at",
    "page", "device_type", "browser",
    "lecture_id", "course_id",
    "error_code", "error_message",
    "duration_sec", "amount",
]


def generate(total: int = 10_000, batch_size: int = 1000) -> None:
    """과거 7일치 이벤트를 랜덤 타임스탬프로 생성하여 저장"""
    client = get_client()
    init_schema(client)

    now   = datetime.now(timezone.utc)
    start = now - timedelta(days=7)

    inserted = 0
    batch: list[list] = []

    print(f"[GEN] 총 {total:,}건 이벤트 생성 시작...")

    for _ in range(total):
        offset_sec  = random.uniform(0, 7 * 24 * 3600)
        occurred_at = start + timedelta(seconds=offset_sec)
        batch.append(build_event(occurred_at))

        if len(batch) >= batch_size:
            client.insert("eventdb.events", batch, column_names=COLUMNS)
            inserted += len(batch)
            print(f"  → {inserted:,}/{total:,} 저장 완료")
            batch.clear()

    if batch:
        client.insert("eventdb.events", batch, column_names=COLUMNS)
        inserted += len(batch)

    print(f"[GEN] 완료: 총 {inserted:,}건 저장")


if __name__ == "__main__":
    total = int(os.getenv("EVENT_COUNT", 10_000))
    generate(total=total)
