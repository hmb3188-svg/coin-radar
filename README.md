# 코인 급등 레이더 (coin-radar)

빗썸 KRW 마켓 공개 API(현재가·캔들·마켓 목록)와 공포·탐욕 지수를 모아
종합 점수(100점), 최근 급등 코인 직전 패턴 유사도, 3개월 일봉 급등 사례 유사도를
계산해 보여 주는 Flask + gunicorn 웹 앱(PWA)입니다.

## 라우트

- `GET /` — 앱 화면(`index.html`)
- `GET /manifest.json`, `GET /sw.js`, `GET /icon-192.png`, `GET /icon-512.png` — PWA 자산
- `GET /api/load` — 캐시된 스캔 결과(90초 TTL) 또는 새 스캔. 최신 빗썸 시세로 가격 필드를 덮어써서 내려줌
- `GET /api/prices` — 초경량 실시간 시세(빗썸 ticker만 단독 호출, 최대 3초 마이크로 캐시). 페이지가 10초마다 호출해 가격·등락률·거래대금 갱신
- `GET /api/scan?refresh=1` — 강제 재스캔
- `GET /api/coin/<symbol>` — 개별 코인 상세(차트·패턴)
- `GET /api/search?q=` — 코인 검색

## 환경변수

- `DATA_DIR` — SQLite 캐시(`coin_cache.db`)를 둘 디렉터리. 기본값 `/tmp` (Render 무료 웹서비스 쓰기 가능 경로)
- `PORT` — 로컬 실행 시 포트(기본 5000)

## 실행

```bash
pip install -r requirements.txt
gunicorn app:app --bind 0.0.0.0:$PORT --workers 1 --threads 8 --timeout 30
```
