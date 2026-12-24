# 레벨 맵

> 구조와 채점 방식: [설계](design.md), [채점 기준(영어)](../slo.md). English: [Level map](../curriculum.md)
> 레벨마다 📖 책(『Stream Processing with Apache Flink』, Hueske·Kalavri, 2019)의 장과 Flink 공식 문서를 읽고 퀘스트로 확인한다. 가이드 끝에는 책 이후 바뀐 것을 정리했다. 레벨 가이드는 영어로 되어 있다.

퀘스트 기호: 🟢 튜토리얼 · 🔵 미션 · 💀 보스전 · 🗺️ 탐험 · 🧠 퀴즈

## Act 1. 시간

| 레벨 | 📖 | 배우는 것 | 미션: 시작 코드의 문제 | 💀 보스전 |
|---|---|---|---|---|
| [L1 First Job](../levels/L1-first-job.md) | 1~3, 5장 | 잡 그래프, 태스크, 슬롯, `keyBy` | 한 플레이어의 이벤트를 모든 태스크에 흩어 놓아 적게 센다 | (없음) |
| [L2 The Quiet Region](../levels/L2-the-quiet-region.md) | 2, 6장 | 이벤트 시간, 워터마크, idleness | 일어난 시각이 아니라 도착한 시각의 윈도우에 센다 | 파티션 하나가 조용해지자 시간이 멈춘다 |
| [L3 Sessions and Stragglers](../levels/L3-sessions-and-stragglers.md) | 6장 | 세션 윈도우, allowed lateness, side output | 플레이 세션을 15초 조각으로 자른다 | 이벤트는 30초 늦게 오고, 대시보드에 허용된 지연은 10초다 |

## Act 2. 상태

| 레벨 | 📖 | 배우는 것 | 미션: 시작 코드의 문제 | 💀 보스전 |
|---|---|---|---|---|
| [L4 Twice and Never](../levels/L4-twice-and-never.md) | 6, 7장 | keyed state, 타이머, 상태 TTL | 중복을 그대로 내보낸다. 뻔한 해법은 영원히 기억한다 | 끝나지 않은 매치를 알린다. 이벤트 순서가 뒤바뀌고 크래시도 난다 |
| [L5 Survive the Crash](../levels/L5-survive-the-crash.md) | 3, 7장 | 체크포인트, 복구, JobManager 고가용성 | 체크포인트가 없고 합계를 일반 필드에 둔다 | TaskManager 크래시 두 번과 JobManager 크래시 |
| [L6 One Receipt](../levels/L6-one-receipt.md) | 3, 8장 | 2단계 커밋, Kafka 트랜잭션과 타임아웃 | 크래시 뒤에 영수증 일부가 두 번 나간다 | 세일 밤의 크래시 세 번 |
| [L7 Ship It](../levels/L7-ship-it.md) | 7, 10장 | 세이브포인트, 오퍼레이터 ID, 상태 스키마 진화 | v2가 v1의 상태를 못 읽는다. 한 번은 에러로, 한 번은 조용히 | 크래시 두 번 사이의 배포 |

## Act 3. 데이터 결합

| 레벨 | 📖 | 배우는 것 | 미션: 시작 코드의 문제 | 💀 보스전 |
|---|---|---|---|---|
| [L8 Two Streams](../levels/L8-two-streams.md) | 5~7장 | 윈도우 조인, interval join, broadcast state | 윈도우로 조인해 긴 매치를 잃는다 | 잡이 도는 중에 규칙이 바뀐다. 규칙마다 적용 시작 시각이 있다 |
| [L9 Ask Outside](../levels/L9-ask-outside.md) | 8장 | async I/O, capacity, 재시도 | 외부 서비스에 한 건씩 묻고 기다린다 | 서비스가 느려지고 실패한다 |
| [L10 In SQL](../levels/L10-in-sql.md) | 문서 | 동적 테이블, 윈도우 Top-N, temporal join | 모두에게 1등을 준다 | 구매 시점의 등급을 붙인다. 등급 테이블은 한동안 조용하다 |
| [L11 Follow the Table](../levels/L11-follow-the-table.md) | 문서 | Flink CDC, Iceberg upsert | 변경을 모두 읽지만 커밋하지 않는다 | 첫 복사 도중의 크래시 |

## Act 4. 운영

| 레벨 | 📖 | 배우는 것 | 미션: 시작 코드의 문제 | 💀 보스전 |
|---|---|---|---|---|
| [L12 The Operator](../levels/L12-the-operator.md) | 9, 10장 | 애플리케이션 클러스터, 업그레이드 모드, 고가용성 | 배포할 때마다 처음부터 시작한다 | JobManager가 죽고, 이어서 배포가 나간다 |
| [L13 The Hot Player](../levels/L13-the-hot-player.md) | 10장 | 백프레셔, 스큐, 사전 집계, unaligned checkpoint | 이벤트마다 한 번씩 쓰는데 세 명이 대부분을 보낸다 | 이벤트의 90%가 세 명에게서 오고 크래시도 난다 |
| [L14 Too Big for Memory](../levels/L14-too-big-for-memory.md) | 7, 10장 | 메모리 구조, RocksDB와 ForSt, 증분 체크포인트 | 힙 600MB에 상태 640MB를 둔다 | 모든 상태를 가지고 1분 안에 복구한다 |
| [L15 Three Times the Traffic](../levels/L15-three-times-the-traffic.md) | 3, 10장 | 병렬도, key group, 어댑티브 스케줄러 | 태스크 두 개에 묶여 있다 | 잡이 도는 중에 머신이 추가된다 |

## 최종 레이드

| 레벨 | 내용 |
|---|---|
| [L16 The Raid](../levels/L16-the-raid.md) | 새 코드는 없다. L6, L9, L13에서 직접 쓴 잡으로 시즌 런칭의 복합 장애를 버틴다. 그다음 아키텍처, 결정 기록, 포스트모템을 쓴다 |

## 랩 구성 요소

| 항상 | 필요한 레벨에서만 |
|---|---|
| Kafka(브로커 1대), RustFS(체크포인트), Flink(JobManager 1대, TaskManager 1~4대) | L11: PostgreSQL, Lakekeeper, CDC와 Iceberg가 든 Flink 이미지 · L12: Flink Kubernetes Operator · L15: 어댑티브 스케줄러 |
