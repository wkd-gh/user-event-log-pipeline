#!/usr/bin/env python3
"""
entrypoint.py
① 이벤트 생성 & ClickHouse 저장
② Metabase DB 연결 자동 설정
"""

import os
from event_generator import generate
from metabase_setup import main as setup_metabase

if __name__ == "__main__":
    total = int(os.getenv("EVENT_COUNT", 10_000))

    print("=" * 55)
    print("STEP 1: 이벤트 생성 & ClickHouse 저장")
    print("=" * 55)
    generate(total=total)

    print()
    print("=" * 55)
    print("STEP 2: Metabase 자동 설정")
    print("=" * 55)
    setup_metabase()

    print()
    print("✅ 완료!")
    print("   Metabase 대시보드 → http://localhost:3000")
    print("   로그인: admin@example.com / adminpassword1!")
