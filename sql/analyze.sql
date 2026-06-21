-- ============================================================
-- 이벤트 로그 집계 분석 쿼리 (ClickHouse SQL)
-- ClickHouse는 표준 SQL과 거의 동일하나
-- toHour(), toYYYYMMDD() 등 날짜 함수가 별도로 존재
-- ============================================================

-- ① 이벤트 타입별 발생 횟수 및 비율
SELECT
    event_type,
    count()                                          AS cnt,
    round(count() * 100.0 / sum(count()) OVER (), 2) AS pct
FROM eventdb.events
GROUP BY event_type
ORDER BY cnt DESC;


-- ② 유저별 총 이벤트 수 / 세션 수 / 총 결제 금액 (상위 20명)
SELECT
    user_id,
    count()                                          AS total_events,
    uniq(session_id)                                 AS sessions,
    min(toDate(occurred_at))                         AS first_seen,
    max(toDate(occurred_at))                         AS last_seen,
    round(sumIf(amount, event_type = 'purchase'), 0) AS total_spent
FROM eventdb.events
GROUP BY user_id
ORDER BY total_events DESC
LIMIT 20;


-- ③ 시간대별(KST = UTC+9) 이벤트 추이
SELECT
    toHour(toTimeZone(occurred_at, 'Asia/Seoul')) AS hour_kst,
    count()                                        AS cnt,
    uniq(user_id)                                  AS unique_users
FROM eventdb.events
GROUP BY hour_kst
ORDER BY hour_kst;


-- ④ 에러 코드별 발생 현황 및 비율
SELECT
    error_code,
    error_message,
    count()                                                            AS cnt,
    round(count() * 100.0 / countIf(event_type = 'error') OVER (), 2) AS pct_in_errors,
    round(count() * 100.0 / count() OVER (), 4)                       AS pct_total
FROM eventdb.events
WHERE event_type = 'error'
GROUP BY error_code, error_message
ORDER BY cnt DESC;


-- ⑤ 강의별 완료율 (lecture_start 대비 lecture_complete 비율)
SELECT
    lecture_id,
    countIf(event_type = 'lecture_start')                                   AS start_cnt,
    countIf(event_type = 'lecture_complete')                                 AS complete_cnt,
    round(countIf(event_type = 'lecture_complete') * 100.0
          / countIf(event_type = 'lecture_start'), 1)                        AS completion_rate_pct,
    round(avgIf(duration_sec, event_type = 'lecture_complete') / 60, 1)     AS avg_duration_min
FROM eventdb.events
WHERE event_type IN ('lecture_start', 'lecture_complete')
  AND lecture_id != ''
GROUP BY lecture_id
HAVING start_cnt > 0
ORDER BY completion_rate_pct DESC
LIMIT 20;
