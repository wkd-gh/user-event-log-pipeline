# 이벤트 로그 파이프라인

> 라이브클래스 플랫폼/데이터 엔지니어링 인턴 채용 과제

---

## 목차

1. [프로젝트 구조](#1-프로젝트-구조)
2. [실행 방법](#2-실행-방법)
3. [이벤트 설계 및 스키마](#3-이벤트-설계-및-스키마)
4. [분석 쿼리](#4-분석-쿼리)
5. [시각화 (Metabase)](#5-시각화-metabase)
6. [선택 과제 A – Kubernetes](#6-선택-과제-a--kubernetes)
7. [선택 과제 B – AWS 아키텍처](#7-선택-과제-b--aws-아키텍처)
8. [구현하면서 고민한 점](#8-구현하면서-고민한-점)

---

## 1. 프로젝트 구조

```
event-pipeline/
├── event_generator.py   # Step 1+2: 이벤트 생성 + ClickHouse 저장
├── metabase_setup.py    # Metabase API로 DB 연결 자동 설정
├── entrypoint.py        # 컨테이너 진입점 (이벤트 생성 → Metabase 설정)
├── sql/
│   └── analyze.sql      # Step 3: 집계 분석 쿼리 5개 (ClickHouse SQL)
├── k8s/
│   ├── secret.yaml      # 선택 A: Secret
│   ├── clickhouse.yaml  # 선택 A: StatefulSet + Service
│   ├── cronjob.yaml     # 선택 A: CronJob (주기적 이벤트 생성)
│   └── metabase.yaml    # 선택 A: Deployment + Service
├── Dockerfile
├── docker-compose.yml
└── requirements.txt
```

---

## 2. 실행 방법

### 사전 요건

| 도구 | 권장 버전 |
|------|-----------|
| Docker | 24+ |
| Docker Compose | v2.x |

### 실행

```bash
# 1. 레포지터리 클론
git clone https://github.com/<your-id>/event-pipeline.git
cd event-pipeline

# 2. 전체 스택 실행
#    ClickHouse → Metabase → 이벤트 생성기 순서로 자동 기동
docker compose up --build
```

### 완료 후 확인

| 항목 | 접속 방법 |
|------|-----------|
| **Metabase 대시보드** | http://localhost:3000 |
| 로그인 | `admin@example.com` / `adminpassword1!` |
| ClickHouse HTTP | http://localhost:8123/ping |

> **이벤트 수 조정**: `docker-compose.yml`의 `EVENT_COUNT` 환경변수를 변경하세요 (기본값 10,000).

### Metabase에서 차트 만들기

1. http://localhost:3000 접속 → 로그인
2. `New → Question` 선택
3. `EventDB (ClickHouse)` → `Events` 테이블 선택
4. 원하는 컬럼으로 집계/필터 후 시각화

또는 `New → SQL query`에서 `sql/analyze.sql`의 쿼리를 직접 실행할 수 있습니다.

### ClickHouse CLI 직접 접속 (선택)

```bash
docker exec -it event-pipeline-clickhouse-1 \
    clickhouse-client --database eventdb

-- 예시
SELECT event_type, count() FROM events GROUP BY event_type;
```

---

## 3. 이벤트 설계 및 스키마

### 이벤트 타입 설계 이유

라이브클래스는 강의 플랫폼이므로 **강의 소비 행동**을 핵심 이벤트로 설계했습니다.

| event_type | 설명 | 생성 비중 |
|---|---|---|
| `page_view` | 페이지 조회 | 40% |
| `lecture_start` | 강의 재생 시작 | 25% |
| `lecture_complete` | 강의 완료 | 15% |
| `purchase` | 강의 구매 | 10% |
| `error` | HTTP 에러 발생 | 10% |

- `page_view`가 가장 많은 건 실제 서비스에서 탐색 행동이 전환보다 훨씬 많기 때문입니다.
- `lecture_start` > `lecture_complete` 비중 차이를 두어 **강의 완료율 분석**이 의미 있도록 설계했습니다.

### 테이블 스키마

```sql
CREATE TABLE eventdb.events (
    event_id       String,                        -- UUID, 중복 방지
    event_type     LowCardinality(String),         -- 카디널리티 낮은 컬럼 최적화
    user_id        String,
    session_id     String,
    occurred_at    DateTime64(3, 'UTC'),           -- 밀리초 + UTC 저장
    page           String,
    device_type    LowCardinality(String),
    browser        LowCardinality(String),
    lecture_id     String,
    course_id      String,
    error_code     Nullable(Int16),
    error_message  String,
    duration_sec   Nullable(Int32),
    amount         Nullable(Float64)
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(occurred_at)    -- 월 단위 파티셔닝
ORDER BY (occurred_at, event_type, user_id);
```

### 스키마 설계 이유

**ClickHouse를 선택한 이유**

이벤트 로그의 특성은 `Write-heavy + Append-only + 시계열 집계`입니다. PostgreSQL 같은 행 기반(Row-oriented) DB는 `COUNT`, `SUM`, `GROUP BY` 같은 집계 쿼리 시 불필요한 컬럼까지 전부 읽어야 하지만, ClickHouse는 컬럼 단위로 저장·압축하기 때문에 집계에 필요한 컬럼만 읽어 속도가 압도적으로 빠릅니다.

| 항목 | PostgreSQL | ClickHouse |
|---|---|---|
| 저장 방식 | Row-oriented | Column-oriented |
| 집계 쿼리 속도 | 보통 | 10~100배 빠름 |
| 압축률 | 보통 | 높음 (컬럼 단위 압축) |
| Append-only 로그 | 가능하나 최적화 아님 | MergeTree로 최적화 |
| Docker 지원 | ✅ | ✅ |

**MergeTree 엔진**

ClickHouse의 기본 스토리지 엔진으로, 대용량 Append-only 데이터에 특화되어 있습니다. 백그라운드에서 데이터를 병합·정렬하여 읽기 성능을 지속적으로 유지합니다.

**`ORDER BY (occurred_at, event_type, user_id)`**

가장 자주 쓰이는 집계 패턴(시계열 조회, 타입별 집계, 유저별 집계)에 맞게 정렬 키를 구성했습니다. ClickHouse는 ORDER BY 컬럼에 자동으로 기본 인덱스(sparse index)를 생성하므로 별도 인덱스 선언이 불필요합니다.

**`LowCardinality(String)`**

`event_type`, `device_type`, `browser`처럼 값의 종류가 적은 컬럼에 적용하면 딕셔너리 인코딩으로 압축률과 쿼리 속도가 향상됩니다.

**`PARTITION BY toYYYYMM(occurred_at)`**

월 단위로 파티셔닝하여 오래된 데이터를 파티션 단위로 삭제하거나 아카이빙할 수 있습니다. 데이터가 쌓일수록 특정 기간 쿼리의 스캔 범위도 줄어듭니다.

---

## 4. 분석 쿼리

`sql/analyze.sql`에 5개 쿼리가 있습니다.

| # | 분석 주제 | 주요 기법 |
|---|---|---|
| ① | 이벤트 타입별 발생 횟수 및 비율 | `count()` + `OVER()` Window Function |
| ② | 유저별 총 이벤트 수 / 세션 수 / 결제 총액 | `uniq()`, `sumIf()` |
| ③ | 시간대별(KST) 이벤트 추이 | `toHour()`, `toTimeZone()` |
| ④ | 에러 코드별 발생 비율 | `countIf()` + Window |
| ⑤ | 강의별 완료율 | `countIf()` 조건부 집계 |

ClickHouse의 `countIf()`, `sumIf()`, `avgIf()` 함수를 사용하면 여러 이벤트 타입을 한 번의 테이블 스캔으로 집계할 수 있어 효율적입니다.

---

## 5. 시각화 (Metabase)

`docker compose up` 실행 후 http://localhost:3000 에 접속하면 Metabase 대시보드를 사용할 수 있습니다.

ClickHouse DB 연결은 `metabase_setup.py`가 Metabase API를 통해 자동으로 설정합니다.

**추천 대시보드 구성**

| 차트 | 쿼리 | 차트 타입 |
|---|---|---|
| 이벤트 타입 분포 | 쿼리 ① | 파이/막대 차트 |
| 시간대별 트래픽 | 쿼리 ③ | 꺾은선 차트 |
| 에러 현황 | 쿼리 ④ | 테이블 |
| 강의 완료율 Top10 | 쿼리 ⑤ | 수평 막대 |

---

## 6. 선택 과제 A – Kubernetes

### 작성한 리소스

| 파일 | 리소스 | 역할 |
|---|---|---|
| `k8s/secret.yaml` | Secret | DB / Metabase 접속 정보를 코드와 분리해 안전하게 주입 |
| `k8s/clickhouse.yaml` | StatefulSet + Service | ClickHouse를 상태 저장 워크로드로 안정적으로 운영 |
| `k8s/cronjob.yaml` | CronJob | 매 시간 정각에 이벤트 생성 Job 자동 실행 |
| `k8s/metabase.yaml` | Deployment + Service | Metabase 대시보드를 무상태 앱으로 배포 |

### 각 리소스를 선택한 이유

**StatefulSet (ClickHouse)**

ClickHouse처럼 디스크에 데이터를 저장하는 DB는 Pod가 재시작되어도 동일한 스토리지에 연결되어야 합니다. Deployment는 Pod마다 새로운 볼륨이 생성되지만, StatefulSet은 Pod 이름이 고정(`clickhouse-0`)되고 PVC가 유지되어 데이터 영속성을 보장합니다.

**CronJob (이벤트 생성기)**

이벤트 생성은 "주기적 배치" 성격의 작업입니다. Deployment처럼 상시 실행할 필요 없이 일정 시각에만 실행하면 되므로 CronJob이 적합합니다. `concurrencyPolicy: Forbid`로 이전 Job이 완료되지 않으면 새 Job이 실행되지 않아 중복 이벤트 생성을 방지합니다.

**Deployment (Metabase)**

Metabase는 무상태(stateless) 앱이므로 Deployment가 적합합니다. Pod 장애 시 자동 재시작되고, 필요 시 `replicas`를 늘려 수평 확장할 수 있습니다.

**Secret**

DB 비밀번호 같은 민감 정보를 코드나 ConfigMap에 하드코딩하지 않고 분리합니다. 실제 운영에서는 AWS Secrets Manager, GCP Secret Manager, 또는 Sealed Secrets와 연동합니다.

---

## 7. 선택 과제 B – AWS 아키텍처

### 아키텍처 구성도

```
[이벤트 생성기]
  ECS Fargate (컨테이너, 서버 관리 불필요)
       │
       │ PUT records
       ▼
[Amazon Kinesis Data Streams]
  실시간 이벤트 스트림 수집 / 버퍼링
       │
       ├──────────────────────────────┐
       │ (실시간)                      │ (배치)
       ▼                              ▼
[AWS Lambda]                [Kinesis Data Firehose]
 이상 이벤트 감지               S3로 자동 배치 전달
 에러율 급등 알림               Parquet 변환 포함
       │                              │
       ▼                              ▼
[Amazon SNS]               [Amazon S3]  ← Raw Layer
 Slack / Email 알림          (파티셔닝: year/month/day)
                                       │
                               [AWS Glue ETL]
                                정제 + 집계 테이블 생성
                                       │
                               [Amazon S3]  ← Processed Layer
                                       │
                        ┌──────────────┴──────────────┐
                        ▼                             ▼
               [Amazon Athena]              [Amazon Redshift]
               서버리스 SQL 분석             대용량 집계 / BI 연동
                        │
                        ▼
               [Amazon QuickSight]
               대시보드 / 시각화
```

### 사용 서비스 및 선택 이유

| AWS 서비스 | 역할 | 선택 이유 |
|---|---|---|
| **ECS Fargate** | 이벤트 생성기 실행 | EC2 인스턴스 관리 없이 컨테이너를 서버리스로 실행 |
| **Kinesis Data Streams** | 실시간 스트림 수집 | 초당 수만 건 이벤트 버퍼링, 여러 소비자(Lambda + Firehose) 동시 연결 |
| **Kinesis Firehose** | S3 자동 배치 전달 | 별도 코드 없이 Parquet 변환 + S3 적재 자동화 |
| **S3** | 원본 + 처리 데이터 저장 | 저비용 오브젝트 스토리지, Athena와 네이티브 연동 |
| **AWS Glue** | ETL (정제, 파티셔닝) | 서버리스 Spark 기반으로 대용량 변환 가능 |
| **Athena** | 집계 SQL 분석 | S3 데이터를 서버리스 SQL로 분석, 스캔 비용만 과금 |
| **QuickSight** | 대시보드 시각화 | Athena 직접 연동, 추가 서버 없이 BI 대시보드 제공 |
| **Lambda** | 실시간 이상 감지 | 서버리스로 에러율 급등 이벤트 처리 |
| **SNS** | 알림 발송 | Lambda 결과를 Slack/Email로 전달 |

### 가장 고민한 부분

**Kinesis vs SQS**: 두 서비스 모두 메시지 큐지만, 이벤트 로그는 **여러 소비자가 동일 스트림을 동시에 소비**해야 합니다(Lambda로 실시간 감지 + Firehose로 S3 적재). SQS는 메시지가 소비되면 삭제되어 복수 소비자 구성이 어렵지만, Kinesis는 샤드 단위로 동일 데이터를 여러 소비자가 독립적으로 읽을 수 있어 선택했습니다.

**Athena vs Redshift**: 소규모 쿼리는 Athena가 서버리스로 비용이 낮지만, 집계 쿼리가 잦고 데이터가 TB 단위를 넘어가면 Redshift가 더 비용 효율적입니다. 현재 아키텍처는 두 가지를 병행해 워크로드에 따라 선택할 수 있게 구성했습니다.

---

## 8. 구현하면서 고민한 점

### 1) DB 선택: PostgreSQL vs ClickHouse

처음에는 가장 익숙한 PostgreSQL을 고려했지만, 이벤트 로그의 특성(Append-only, 시계열 집계)을 생각하면 컬럼형 DB가 더 적합하다고 판단했습니다. ClickHouse는 공식 Docker 이미지가 있어 `docker compose up` 조건도 만족하고, 선택 이유를 명확히 설명할 수 있어 최종 선택했습니다.

### 2) Docker Compose 기동 순서 문제

ClickHouse → Metabase → 앱 순서로 기동해야 하는데, 단순히 `depends_on`만으로는 프로세스 기동과 서비스 준비 완료를 구분하지 못합니다. `healthcheck` + `condition: service_healthy`로 실제 서비스가 응답할 때까지 다음 컨테이너가 기다리도록 구성했고, `event_generator.py`에도 재시도 로직을 추가해 이중으로 방어했습니다.

### 3) Metabase JVM 기동 시간

Metabase는 JVM 기반이라 컨테이너가 떠도 실제 API 응답까지 60초 이상 걸립니다. `start_period: 60s`를 설정해 헬스체크가 이 시간 내에 실패해도 비정상으로 판단하지 않도록 했습니다.

### 4) ClickHouse `LowCardinality` 최적화

`event_type`, `device_type`, `browser`처럼 값의 종류가 적은 컬럼에 `LowCardinality(String)` 타입을 적용했습니다. 내부적으로 딕셔너리 인코딩을 사용해 저장 공간과 쿼리 속도 모두 개선됩니다.

### 5) 구현하지 못한 부분

**실시간 스트리밍**: 현재는 배치로 이벤트를 생성하지만, 실제 서비스라면 Kafka Producer로 이벤트를 전송하고 Consumer가 ClickHouse에 적재하는 구조가 더 현실적입니다. ClickHouse는 Kafka Engine 테이블을 통해 Kafka와 네이티브하게 연동할 수 있습니다.

**Metabase 대시보드 자동 생성**: DB 연결까지는 API로 자동화했지만, 대시보드/차트 생성은 Metabase API가 복잡하여 수동 구성으로 남겨뒀습니다. 실제로 구현한다면 Metabase의 `POST /api/card` API를 활용할 수 있습니다.
