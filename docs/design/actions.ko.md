# 쓰기 기능 설계

상태: 다섯 단계 모두 승인. 다섯 단계를 모두 구현했습니다.

flinktop에 클러스터를 바꾸는 기능을 넣되, 켜지 않은 사용자에게는 지금과 똑같은 읽기 전용 도구로 남깁니다.
한 번에 넣지 않고 위험이 낮은 것부터 한 단계씩, 단계마다 따로 승인받아 진행하기를 제안합니다.

| 단계 | 기능 | 잘못됐을 때 |
|---|---|---|
| 1 | 안전장치 전체와 checkpoint 실행 | 부하가 늘고, checkpoint 실패가 job 실패로 이어질 수 있음 |
| 2 | savepoint 생성 | 위와 같고, 저장 공간을 계속 차지함 |
| 3 | savepoint 후 중지 | 서비스 중단. savepoint에서 다시 시작할 수 있음 |
| 4 | cancel | 서비스 중단. checkpoint까지 지워지면 상태를 되찾을 수 없음 |
| 5 | rescale | job 재시작. Adaptive Scheduler에서만 가능 |

jar 업로드와 실행, jar 삭제, 클러스터 종료, savepoint 삭제, `drain`은 넣지 않습니다. jar 실행은 임의 코드
실행과 같고, 나머지는 얻는 것에 비해 잃을 수 있는 것이 큽니다.

실수 한 번으로 상태를 영영 잃을 수 있으므로 보증 등급은 가장 높은 A로 둡니다. 단계마다 보안 검토, 독립 감사,
사람의 리뷰를 모두 거쳐야 릴리즈할 수 있습니다.

## 측정한 사실

2026-12-26과 28일에 Flink 2.0과 2.3 임시 클러스터에서 주로 `StateMachineExample`로 확인했습니다. 2.1에서 본 것은
표에 적었습니다. 기본 scheduler가 기준이고, Adaptive Scheduler는 2.3에서만 봤습니다.

| 해 본 것 | 결과 | 설계에 주는 의미 |
|---|---|---|
| savepoint나 checkpoint 실패 | 접수는 `202`, 상태 조회는 `COMPLETED`. 원인은 savepoint가 `failure-cause`, checkpoint가 `failureCause`에 담김 | 둘 다 성공의 증거가 아님 |
| 2.0에서 savepoint 요청 | operator가 state를 저장하다 `UnsupportedOperationException: Not supported yet`으로 실패하고 job이 재시작 | savepoint도 무해한 동작이 아님 |
| 같은 `triggerId`로 연달아 세 번 요청 | savepoint는 하나만 생김 | 중복을 막는 열쇠로 쓸 수 있음. 시간이 지났거나 JobManager가 바뀐 뒤는 미확인 |
| 다른 `triggerId`로 중지를 두 번 요청 | 2.3에서 첫 요청은 실패로, 둘째는 성공으로 나오고 job은 `FINISHED` | 실패 응답만 보고 job이 살아 있다고 말하면 안 됨 |
| 중지 직후 cancel | 중지는 실패하고 job은 `CANCELED` | cancel이 진행 중인 savepoint를 없앰 |
| TaskManager와 공유하지 않는 경로로 중지를 한 번 요청 | 2.3에서 경로가 나오고 job은 `FINISHED` | Flink가 성공이라 해도 다시 시작할 수 있다는 보장은 아님 |
| 중지를 연달아 세 번, `triggerId` 두 개로 요청 | 2.3에서 한 번 job이 `FAILED`로 끝남. 원인은 분리하지 못함 | 중지 실패가 job을 살려 둔다는 보장이 없음 |
| cancel | 기본 설정에서 마지막 checkpoint가 디스크에서 사라짐. `RETAIN_ON_CANCELLATION`이면 남음 | 확인 창에서 가장 먼저 알려야 함 |
| cancel 뒤 상태 조회 | 약 3초 동안 계속 `RUNNING` | 그동안 다시 누르게 유도하면 안 됨 |
| `web.cancel.enable: false`에서 cancel 요청 | `202`를 받고 실제로 취소됨 | Flink는 이 설정을 API에서 막지 않으므로 flinktop이 지켜야 함 |
| savepoint 경로 설정이 없음 | `400` | 요청하기 전에 알려 줄 수 있음 |
| 중지할 때 job 상태 | 2.0과 2.3에서 경로가 나온 뒤에도 1~3초 동안 `RUNNING`으로 답한 뒤 `FINISHED` | 경로가 나온 뒤에도 job을 계속 확인 |
| application mode에서 `NATIVE` 형식으로 중지 | 2.0과 2.3에서 경로를 한 번 답한 뒤 0.3초 안팎에 JobManager가 내려가 연결이 끊김 | 받은 경로를 잃지 않아야 함. `FINISHED`는 못 볼 수 있음 |
| ZooKeeper HA에서 JobManager 재시작 | 2.3에서 이전 savepoint의 `triggerId` 조회가 `404`. job은 살아나지만 시작 시각이 바뀜 | flinktop은 다른 job으로 보아 잠금이 풀림. 보낸 기록은 job이 다시 시작되기 전의 것이라고 밝히고 계속 보여 줌 |
| 중지하는 도중에 JobManager가 죽음 | 1.20.0, 2.0, 2.3에서 HA가 있으면 job이 다시 `RUNNING`, 없으면 사라짐. 요청 번호는 `404`이고, `_metadata`가 없는 savepoint 폴더가 남음 | 결과는 `unknown`. job이 사라져도 결과를 화면에 남김 |
| 중지하는 도중에 TaskManager가 죽음 | 1.20.0, 2.0, 2.3의 기본 scheduler와 2.3의 Adaptive Scheduler에서 중지가 실패하고 job이 재시작 | 실패로 표시 |
| 같은 상황, 1.20.0과 2.0의 Adaptive Scheduler | task가 모두 `FAILED`인데 job은 `RUNNING`, savepoint는 `IN_PROGRESS`로 답함. checkpoint timeout을 40초로 두자 그때 실패하고 job이 다시 시작. 그 전에 cancel하면 `CANCELED` | "not done yet"으로 표시하고 이유를 알림. cancel만 제공 |
| rescale을 요청한 직후 TaskManager가 죽음 | 1.20.0, 2.0, 2.3에서 새 병렬도로 다시 시작 | 성공으로 표시 |
| rescale을 요청한 직후 JobManager가 죽음, HA 사용 | 1.20.0, 2.0, 2.3에서 새 병렬도로 살아나고 시작 시각이 바뀜 | 다른 job일 수 있으므로 `unknown`. 병렬도는 Vertices에서 보임 |
| savepoint가 진행 중일 때 rescale | 1.20.0, 2.0, 2.3에서 savepoint가 먼저 끝나고 rescale도 성공 | 경고만 하고 막지 않음 |
| savepoint를 요청한 뒤 다른 사람이 rescale | 2.0에서는 성공, 1.20.0과 2.3에서는 `Checkpoint Coordinator is suspending`으로 실패 | rescale이 savepoint를 깨뜨릴 수 있음 |
| Kubernetes의 application mode에서 proxy를 거쳐 중지와 cancel | 2.3에서 클러스터가 1~2초 안에 사라지고 proxy가 `502`, 이어서 `404`로 답함 | savepoint 경로는 남김. cancel은 `unknown`이고 이유를 알림 |
| `web.cancel.enable: false`에서 중지 요청 | 2.0과 2.3에서 그대로 중지됨 | cancel과 마찬가지로 flinktop이 지켜야 함 |
| `CLAIM`으로 복원한 job의 원래 savepoint | 2.0과 2.3에서 중지하기 전, 실행 중에 이미 지워짐. `NO_CLAIM`이면 중지한 뒤에도 남음 | 중지의 확인 창에서 복원에 쓴 경로를 알림 |
| `CLAIM`으로 복원한 직후 cancel | 2.0과 2.3에서 원래 savepoint가 지워짐. 첫 checkpoint가 끝났는지는 재지 않음 | cancel의 확인 창에서도 복원에 쓴 경로를 알림 |
| `RESTARTING`이거나 slot이 모자라 실행되지 못하는 job을 cancel | 2.0과 2.3에서 3초 안팎에 `CANCELED` | 실행 중이 아닌 job에도 제공 |
| 이미 `CANCELED`인 job을 다시 cancel | 2.0과 2.3에서 `202`, 상태는 그대로 | 다시 보내도 해가 없음. `202`는 취소됐다는 증거가 아님 |
| 만들 수 없는 경로로 중지 | 2.0과 2.3에서 실패하고 job은 계속 `RUNNING` | 실패가 곧 중지는 아님 |
| 2.0과 2.1에서 `StateMachineExample`의 savepoint를 두 형식으로 생성 | `CANONICAL`은 state backend와 상관없이 실패하고 job이 재시작. `NATIVE`는 성공 | 형식에 따라 job이 재시작할 수 있음 |
| `execution.checkpointing.savepoint-dir`와 `state.savepoints.dir`를 다르게 설정 | 2.0과 2.3 모두 앞의 것에 저장 | 앞의 것부터 읽음 |
| 클러스터와 job에 경로를 다르게 설정 | 2.3에서 클러스터의 경로에 저장 | job 설정은 보지 않음 |
| checkpoint가 꺼진 job의 savepoint | 2.0과 2.3에서 성공 | 제공하되, 실패하면 돌아갈 checkpoint가 없다고 경고 |
| Adaptive가 아닌 job에 rescale 정보 조회 | `500` | `/config`의 `web-rescale`이 켜진 때만 조회 |
| 일부 vertex만 담은 rescale | `400` | 모든 vertex를 함께 보내야 함 |
| Adaptive Scheduler의 job을 rescale | 2.0과 2.3에서 16~26초 뒤 병렬도가 바뀜. 마지막 checkpoint로 복원하고 job의 시작 시각은 그대로 | 바뀌는 것을 볼 때까지 진행 중으로 표시. 같은 job으로 알아볼 수 있음 |
| slot 4개인 클러스터에서 상한을 9로 rescale | 2.0과 2.3에서 60초 뒤 병렬도 4 | 목표에 닿지 않으면 성공이 아님 |
| 하한과 상한을 slot보다 많은 9로 rescale | 2.0과 2.3에서 `200`이고 30초 동안 1로 계속 실행 | 하한은 올리지 않음 |
| checkpoint 간격이 10분인 job을 rescale | 2.0과 2.3에서 110초 동안 그대로 | 다음 checkpoint를 기다리는 것으로 추정. 오래 걸려도 실패가 아님 |
| checkpoint가 꺼진 job을 rescale | 2.0과 2.3에서 복원 없이 병렬도가 바뀜 | Flink가 막지 않으므로 flinktop이 막음 |
| 상한 0, 하한보다 작은 상한, 최대 병렬도를 넘는 상한 | `400` | 입력할 때 먼저 막음 |
| rescale 두 개를 동시에 요청 | 2.0과 2.3에서 하나는 `200`, 하나는 `409` | `409`는 거절 |
| rescale 직후 다시 조회 | 2.0과 2.3에서 요청한 값이 바로 보임 | 응답을 잃어도 이 값으로 접수됐는지 판단 |

## 안전 요구사항

### 켜기

- **R1 기본은 읽기 전용.** `--allow-actions`로 시작했을 때만 쓰기 기능이 있습니다. 환경 변수나 화면 안에서
  켜는 방법은 두지 않습니다. 셸 설정에 남아 다른 클러스터에 적용되는 일을 막기 위해서입니다.
- **R2 주소 명시.** `--allow-actions`는 `--url`을 직접 적었을 때만 받습니다. port-forward 착각까지 막지는
  못하므로, 클러스터를 구분하는 일은 R9와 R11이 맡습니다.
- **R3 구조로 분리.** 쓰기 요청을 보낼 수 있는 타입을 따로 두고, 옵션이 있을 때만 만듭니다. 지금의 `Client`는
  GET만 할 수 있는 상태로 둡니다.
- **R4 항상 보이는 표시.** 켜져 있으면 모든 화면의 header에 `ACTIONS ON`과 클러스터 주소가 나옵니다.

flinktop의 읽기 전용은 실수를 막을 뿐 권한 통제가 아닙니다. REST 주소에 접근할 수 있는 사람은 누구나 같은
요청을 보낼 수 있습니다. 이 점을 SECURITY에 적습니다.

### 대상 고르기

- **R5 job 화면에서만.** `x`를 누르면 동작 메뉴가 열립니다. Jobs 목록에는 두지 않습니다. 목록은 갱신되며
  순서가 바뀌어 엉뚱한 행을 고를 수 있습니다. 동작마다 단축키를 두지도 않습니다.
- **R6 대상 고정.** 메뉴를 여는 순간의 job ID, 이름, 시작 시각을 고정합니다. 화면이 갱신돼도 바뀌지 않습니다.
- **R7 보내기 직전 재확인.** job, checkpoint, 보존 설정을 다시 조회합니다. 이름이나 시작 시각이 달라졌거나,
  그 동작을 할 수 없는 상태가 됐거나, 조회에 실패하면 보내지 않고 끝냅니다. 확인 창에 보여 준 다른 내용이
  달라졌으면 새 내용으로 다시 확인받습니다. 조회
  값이 몇 초 늦을 수 있어 이 확인이 경쟁 상황을 모두 막지는 못합니다.
- **R8 제공 조건.** `/config`의 `web-cancel`이 꺼져 있으면 cancel과 중지를, `web-rescale`이 꺼져 있으면
  rescale을 제공하지 않고 이유를 보여 줍니다. `/config`를 읽지 못해도 제공하지 않습니다. batch job에는 진행한
  작업을 잃는다는 경고와 함께 cancel만 제공합니다. checkpoint가 꺼진 job에는 state가 빈 채 재시작할 수 있는
  rescale을 제공하지 않습니다.

### 확인 받기

- **R9 직접 입력.** 중지, cancel, rescale은 job ID 앞 6자를 입력하고 `Enter`를 눌러야 보냅니다. checkpoint와
  savepoint는 `yes`를 입력합니다. `y` 하나로 실행되는 동작은 없습니다. 앞 6자가 모두 `0`이면 여러 클러스터의
  job ID가 같을 수 있으므로 job 이름을 입력받습니다.
- **R10 새는 입력 차단.** bracketed paste를 켜서 붙여넣기를 구별하고 무시합니다. Windows처럼 구별할 수 없는
  곳에서도 막도록, 여러 키가 한꺼번에 도착하면 모두 버립니다. 확인 창이 열리기 전에 쌓인
  입력을 버리고, 열린 뒤에도 잠시 입력을 받지 않습니다. SSH에서 늦게 도착하는 키까지 막기 위해서입니다.
  터미널이 작아 질문 전체가 보이지 않으면 입력을 받지 않습니다.
- **R11 결과를 먼저 설명.** 확인 창은 주소, 클러스터 식별자, job 이름, 상태와 함께 그 job에 실제로 일어날 일을
  알려 줍니다. 필요한 값을 읽지 못했으면 안전하다고 추정하지 않고 모른다고 적습니다. 다음은 반드시 경고합니다.
  - cancel로 지워질 checkpoint와 그 나이
  - 다른 사람이나 배포 도구가 시작한 것까지 포함해, 지금 진행 중인 savepoint
  - job이 복원에 쓴 savepoint나 checkpoint. 복원 방식에 따라 함께 지워질 수 있음
  - `file:`로 시작하는 저장 경로. 그 장비의 디스크에만 있을 수 있음

```text
┌ Cancel job ────────────────────────────────────────────────────────┐
│ http://flink.example:8081   cluster orders-prod                    │
│ orders-enrichment   RUNNING for 12d   3f9a1c…                      │
│                                                                    │
│ The job stops now, without a savepoint.                            │
│ Its checkpoints will be DELETED. The latest, 41, is 32s old.       │
│ To be able to resume, use "Stop with savepoint" instead.           │
│                                                                    │
│ Type 3f9a1c to cancel this job: _                                  │
└ esc leaves the job running ────────────────────────────────────────┘
```

### 보내기

- **R12 자동 재시도 없음.** 쓰기 요청은 한 번만 보내고 redirect를 따라가지 않습니다. 환경 변수로 설정된 proxy도
  쓰지 않습니다. 쓰기 요청마다 새 연결을 씁니다.
- **R13 추적 번호를 먼저 정함.** `triggerId`는 flinktop이 무작위로 만들고, 보내기 전에 화면에 보여 줍니다.
  응답을 받지 못해도 이 번호로 조회합니다. `404`는 접수되지 않았다는 증거로 보지 않습니다. JobManager가 바뀌었을
  수 있기 때문입니다. cancel과 rescale에는 번호가 없으므로 job을 조회해 확인합니다.
- **R14 job마다 하나씩.** 진행 중이거나 결과가 `unknown`인 동작이 있으면 같은 job에 새 동작을 받지 않습니다.
  `unknown`인 동작은 같은 `triggerId`로만 다시 보낼 수 있습니다. 확인하는 사이에 먼저 보낸 것의 결과가 나오면
  다시 보내지 않습니다. 같은 job인지는 ID, 이름, 시작 시각으로 판단합니다. 예외는 cancel입니다. 멈춘 savepoint 때문에 job을
  내리지 못하면 안 되므로 허용하되, 진행 중인 savepoint가 있으면 그것을 잃는다는 확인을 한 번 더 받습니다.
  결과가 `unknown`인 cancel과, `unknown`이거나 목표를 기다리는 rescale은 다른 동작을 막지 않습니다. 막으면 계속 실행 중인 job에 cancel만
  남기 때문입니다.

### 결과 알리기

- **R15 증거가 있을 때만 성공.** 아래 조건을 모두 만족해야 성공이라고 표시합니다.

| 동작 | 성공 조건 |
|---|---|
| checkpoint | `failure-cause`가 없고 `checkpointId`가 있음 |
| savepoint | `failure-cause`가 없고 `location`이 있음 |
| 중지 | `location`이 있고 job이 `FINISHED`. 다시 시작할 수 있다고는 말하지 않음 |
| cancel | job이 `CANCELED` |
| rescale | 병렬도가 실제로 목표값으로 바뀌고 job이 `RUNNING`. 처음부터 범위 안이었다면 바뀐 것이 없다고 표시 |

- **R16 실패와 모름을 구분.** timeout, 연결 끊김, 중간 proxy가 만들 수 있는 `502`와 `504`는 실패가 아니라
  `unknown`으로 표시하고 조회를 계속합니다. 실패했을 때도 job의 현재 상태를 함께 보여 줍니다.
- **R17 끝낼 때도 남김.** 진행 중에 `q`나 `Esc`로 종료하려 하면 동작은 클러스터에서 계속된다고 알리고,
  한 번 더 누르면 종료합니다. `Ctrl-C`는 바로 종료합니다. 종료한 뒤 터미널에
  이번 실행에서 보낸 동작, job ID, `triggerId`, 결과, savepoint 경로를 출력합니다. 실패했다면 원문 전체를
  출력합니다. 이미 만들어진 savepoint 경로가 그 안에만 있을 수 있습니다. 파일은 쓰지 않습니다.

## 코드 구조

- `src/actions.rs`: 요청을 보내는 `Actions`와 결과 판정. 옵션이 있을 때만 만들어 별도 스레드에서 실행하므로
  화면 갱신과 서로 막지 않습니다.
- `src/actions/confirm.rs`: 메뉴와 확인 창의 상태. 고정한 대상과 입력만 다루며 요청을 직접 보내지 못합니다.
- `src/actions/desk.rs`: job마다 하나라는 잠금, 보낸 동작의 기록, 종료할 때의 출력.
- `src/ui/actions.rs`: 그리기.
- 확인이 끝나야 만들 수 있는 `Confirmed` 값을 `Actions`가 인자로 받습니다. 이 타입은 `confirm.rs`에 두고
  필드를 공개하지 않아, 다른 곳에서는 만들 수 없게 합니다.

`Client`에 쓰기 메서드를 더하는 방법이 코드는 더 적습니다. 하지만 읽기 전용이라는 보장을 매번 리뷰로 확인해야
하므로 택하지 않았습니다.

## 구현하며 정한 것

요구사항에 없던 동작입니다. 바꾸고 싶은 것이 있으면 알려 주세요.

- 결과는 처음 10번은 1초마다, 그다음에는 15초마다 끝날 때까지 조회합니다. Flink 2.0이 모르는 번호를 물을 때마다
  ERROR를 남기기 때문입니다.
- `unknown`은 저절로 풀리지 않습니다. 기록은 메모리에만 있어 flinktop을 다시 시작하면 잠금도 사라집니다.
- `408`을 뺀 `3xx`와 `4xx`는 거절로 보고 아무 일도 없었다고 판단합니다. 다시 보낸 요청이 거절되면 처음 것이
  실행됐을 수 있으므로 `unknown`으로 둡니다.
- checkpoint는 `RUNNING`인 streaming job에서 주기적 checkpoint가 켜져 있을 때만 제공하고, job에 설정된 종류로
  실행합니다.
- 클러스터 식별자는 Kubernetes, YARN, HA 설정 순으로 찾습니다. 읽지 못하면 모른다고 표시하고 진행을 허용합니다.
- 확인 창은 질문이 보인 뒤 0.5초 동안 입력을 받지 않습니다. 요청의 timeout은 10초이고, 갱신 주기가 더 길면 그
  값을 씁니다.
- job 화면에는 그 job에 보낸 최신 동작 하나의 결과만 보이고, 실패 원인은 마지막 `Caused by`만 보입니다. 전체는
  종료할 때 출력합니다. `SIGTERM`이나 터미널이 닫혀 끝나면 출력하지 못합니다.
- 다시 보낸 뒤에도 먼저 보낸 요청의 조회는 계속합니다. 먼저 끝을 알아낸 쪽의 결과를 씁니다.
- 종료 경고는 다른 키를 누르면 사라지고 처음부터 다시 묻습니다.
- savepoint는 Flink의 기본값인 canonical 형식으로만 만듭니다. state backend를 바꿀 수 있는 형식이기 때문입니다.
  2.0과 2.1에서 job이 재시작한 적이 있으므로, 실패하면 job이 재시작하거나 실패할 수 있다고 항상 경고합니다.
- savepoint도 `RUNNING`인 streaming job에서만 제공합니다. 빈 경로 설정은 없는 것으로 봅니다.
- 진행 중인 savepoint는 checkpoint 확인 창에서도 알립니다. Flink가 최근 checkpoint만 알려 주므로 오래 걸리는
  savepoint는 목록에서 밀려나 보이지 않을 수 있습니다. 그럴 수 있으면 모른다고 표시합니다.
- savepoint 경로에 든 사용자 이름과 비밀번호는 가리지 않습니다. 노드 화면의 설정에도 그대로 나옵니다.
- 결과는 화면에 네 줄까지 나옵니다.
- savepoint 요청에는 확인 창에 보여 준 경로를 담습니다. 경로를 읽지 못했거나 설정이 없으면 보내지 않습니다.
  scheme이 없는 경로도 `file:`처럼 경고합니다.
- 중지에서 savepoint 경로는 받았지만 job이 끝난 것을 보지 못하면 `saved`로 표시합니다. 성공도 실패도 아니며, 경로를
  계속 보여 주고 job 상태만 다시 조회합니다. 이 동안 같은 job에 새 동작을 받지 않습니다.
- 경로를 받은 뒤 job이 `FAILED`나 `CANCELED`가 되면 실패로 표시하고 경로도 함께 보여 줍니다.
- 중지가 실패하면 4초 기다렸다가 job 상태를 읽습니다. 바로 읽으면 끝난 job을 `RUNNING`이라고 할 수 있습니다.
- job 이름을 입력받아야 하는데 비어 있거나 보이는 대로 입력할 수 없는 이름이면 job ID 전체를 입력받습니다.
- 결과를 조회하는 중에 job의 이름이나 시작 시각이 달라지면 다른 job으로 보고 상태를 `unknown`으로 둡니다.
- 중지도 `RUNNING`인 streaming job에서만 제공합니다.
- 복원 방식은 REST로 알 수 없으므로, 복원한 경로가 있으면 `CLAIM`일 때 지워진다고만 알립니다.
- cancel은 끝났거나 이미 `CANCELLING`인 job을 뺀 모든 상태에서 제공합니다. 재시작을 반복하는 job을 내리는 데 쓰기
  때문입니다. 그래서 cancel에서는 확인 뒤 job 상태가 바뀌어도 다시 묻지 않습니다.
- 새 checkpoint가 끝났거나 복원에 쓴 경로가 바뀐 것만으로는 다시 묻지 않습니다. 재시작을 반복하는 job에서는 계속
  바뀌어 보낼 수 없게 되기 때문입니다. checkpoint가
  생기거나 없어지거나, 파일에 남는지 또는 보존 설정이 달라지면 다시 묻습니다.
- savepoint가 진행 중이거나 그런지 읽지 못했으면, job ID를 입력받은 뒤 `lose it`을 한 번 더 입력받습니다. flinktop이
  보낸 savepoint나 중지가 끝나지 않았거나 결과를 모를 때도 같습니다. 진행 중인 수가 목록에 보이는 것보다 많으면,
  오래 걸리는 savepoint가 목록에서 밀려난 것일 수 있어 모르는 것으로 봅니다.
- cancel을 보낸 뒤 처음 10번 조회하는 동안은 job이 `RUNNING`이어도 진행 중으로 보고, 그 뒤로는 `unknown`으로 둡니다.
  응답을 받지 못했다면 `CANCELLING`이나 `CANCELED`를 볼 때까지 `unknown`입니다. `unknown`인 cancel을 다시 보내면 기록을
  하나로 합치고, 그것이 거절돼도 `unknown`으로 둡니다.
- cancel이 진행 중이면 두 번째 cancel을 포함해 모두 받지 않습니다. 다른 동작이 진행 중이면 메뉴에 cancel만 나오고
  이유를 알려 줍니다.
- cancel을 보낸 뒤 job이 `FINISHED`나 `FAILED`로 끝나면 실패로 표시합니다.
- 화면에는 cancel의 결과와 함께, 그 전에 보낸 다른 동작의 결과도 보입니다. savepoint 경로가 가려지지 않게 하기
  위해서입니다.
- checkpoint의 나이는 JobManager의 시계로 계산한, 조회한 순간의 값입니다. 보존 여부는 `externalization`이 켜져 있고
  취소할 때 지우지 않는 설정일 때만 남는다고 봅니다. 값이 없으면 모른다고 표시합니다.
- "Stop with savepoint"는 그 순간 실제로 고를 수 있을 때만 권합니다.
- rescale은 vertex마다 새 병렬도를 입력받습니다. job 전체에 숫자 하나를 적용하면 일부러 1로 둔 vertex까지 바뀝니다.
  입력한 값은 상한이 됩니다. 하한은 새 상한보다 클 때만 낮추고, 바꾸지 않은 vertex는 읽은 값을 그대로 보냅니다.
- rescale은 `RUNNING`인 streaming job에서만 제공합니다. 완료된 checkpoint가 아직 없으면 상태를 잃을 수 있다고
  경고하되 막지는 않습니다.
- 처음 16번 조회하는 약 100초 동안은 진행 중으로 봅니다. 그 뒤에도 목표에 닿지 않으면 성공이나 실패가 아닌
  "not done yet"으로 표시하고, 지금 병렬도를 보여 주며 계속 조회합니다.
- 결과를 모르거나 목표를 기다리는 rescale은 다른 동작을 막지 않습니다. 되돌리는 방법이 새 rescale뿐이기 때문입니다.
- 접수된 뒤 바꾸려던 vertex의 상한이 달라지면 다른 요청이 들어온 것으로 보고 실패로 표시합니다. 누가 보냈는지는 알
  수 없습니다. 다른 vertex만 바뀌었다면 요청이 살아 있으므로 계속 조회합니다. 도중에 job이 끝나도 실패입니다.
- 바꾼 vertex가 목표 병렬도이고 `RUNNING`이거나 `FINISHED`여야 성공입니다. 끝이 있는 source는 job보다 먼저 끝납니다.
- 이미 목표 병렬도로 실행 중이어서 상한만 바뀌면 그렇다고 알리고, 결과도 바뀐 것이 없다고 표시합니다.
  slot이 모자라 목표보다 적게 실행 중일 때 상한을 낮추면, 목표에 닿을 때까지 "not done yet"입니다.
- vertex는 Vertices 표와 같은 번호와 함께 보여 주고, 확인 창에서는 이름을 자르지 않습니다. 앞부분이 같은 이름이
  많기 때문입니다. 종료할 때의 출력에도 요청한 vertex와 병렬도를 남깁니다.
- 1부터 최대 병렬도까지만 받습니다. 바뀌는 vertex가 없으면 진행하지 않습니다. 기준은 지금 병렬도가 아니라 상한입니다.
- 병렬도를 입력하는 화면에는 R10을 적용하지 않습니다. 여기서는 아무것도 보내지 않고, 뒤이은 확인 창이 R10을 지킵니다.
- 진행 중인 savepoint가 있으면 rescale 때문에 실패할 수 있다고 알리되, cancel처럼 한 번 더 묻지는 않습니다. 반대로
  끝나지 않은 rescale이 있으면 savepoint와 중지의 확인 창에서 알립니다.
- vertex 정보는 rescale을 고를 때만 조회합니다. 다른 동작, 특히 cancel이 이 조회 때문에 늦어지거나 막히지 않습니다.
  두 조회에서 나온 vertex가 서로 다르면 rescale을 거절합니다.
- 확인하는 사이 병렬도나 요구 값이 바뀌면 입력한 값을 지우고 처음부터 다시 입력받습니다.
- cancel과 rescale에는 `triggerId`가 없으므로 확인 창과 종료할 때의 출력에도 나오지 않습니다.
- 보낸 결과는 job ID만으로 찾아 job 화면에 보여 줍니다. JobManager가 죽어 job이 사라지거나 시작 시각이 바뀌었을 때
  가장 필요하기 때문입니다. 시작 시각이 다르면 다시 시작되기 전에 보낸 것이라고, 이름이 다르면 어느 job에 보냈는지
  앞에 적습니다. 잠금은 전처럼 이름과 시작 시각까지 같은 job에만 걸립니다.
- 중지하는 중에 job이 `RUNNING`인데 실패한 task가 있고 실행 중인 task가 없으면 "not done yet"으로 표시하고, 그동안은
  cancel만 받습니다.
- application mode에서는 `CANCELED`를 보기 전에 클러스터가 내려가 `unknown`으로 남을 수 있습니다.
- 메뉴는 checkpoint가 선택된 채로 열립니다. `unknown`을 다시 보낼 때는 처음 보낸 동작과 cancel만 나옵니다.
- `--insecure`와 함께 쓰는 것을 막지 않고 SECURITY에서 경고합니다.
- `--url`에 넣은 사용자 이름과 비밀번호는 화면에 보이지 않습니다.

## 검증 계획

요구사항마다 테스트를 하나 이상 연결하고, 아래 대응표에 적습니다. 특히 다음을 확인합니다.

- 옵션 없이 모든 키를 눌러도 서버가 받은 요청이 GET뿐인지
- 입력이 틀리거나, 상태가 바뀌거나, 조회가 실패하면 요청이 0건인지
- 응답 직전에 연결을 끊어도 요청이 정확히 1건이고 `unknown`으로 나오는지
- `202` 뒤의 `failure-cause`를 성공으로 표시하지 않는지
- Flink 2.0부터 2.3까지 실제로 실행한 결과가 화면과 맞는지

실제 쓰기 테스트는 스크립트가 직접 띄운 임시 클러스터에서만 돌리고, 주소를 인자로 받지 않게 합니다. 실수로 진짜
클러스터를 가리킬 수 없게 하기 위해서입니다.

### 1단계 대응표

`smoke`는 `tools/smoke-actions.sh`이고, 나머지는 `cargo test`의 테스트 이름입니다. 2026-12-26에 안전장치를 하나씩
없애 테스트가 실패하는지 감사했고, 그때 드러난 공백을 채웠습니다.

| 요구사항 | 확인 |
|---|---|
| R1, R2 | `actions_need_the_flag_and_an_address_given_with_it`, smoke의 "nothing is sent without the flag" |
| R3 | `the_dialog_opens_only_on_a_job_and_with_the_flag` |
| R4 | smoke의 "the header says so in the list too" |
| R5 | `the_dialog_opens_only_on_a_job_and_with_the_flag`, smoke의 목록 화면 확인 |
| R6, R7 | `sends_nothing_when_the_second_look_fails_or_finds_another_job`, `asks_again_when_the_job_changed_after_the_answer` |
| R8 | `offers_a_checkpoint_only_where_one_can_be_taken`, `unreadable_checkpoint_settings_are_not_taken_for_a_value` |
| R9 | `sends_only_after_the_whole_word_and_a_second_look` |
| R10 | `ignores_what_was_typed_before_the_question_could_be_read`, `takes_no_answer_to_a_question_that_was_not_on_the_screen`, `keys_that_arrive_together_do_not_count`, smoke의 붙여넣기 |
| R11 | `the_question_names_the_target_and_what_can_go_wrong`, `names_the_cluster_by_what_runs_it` |
| R12 | `a_lost_answer_is_unknown_and_the_request_is_not_repeated`, `goes_straight_to_the_confirmed_address_on_a_new_connection`, `takes_no_proxy_from_the_environment` |
| R13 | `asks_about_the_very_id_it_sent_until_the_end_is_known`, `trigger_ids_have_the_form_flink_expects_and_differ` |
| R14 | `a_running_action_locks_its_job`, `an_unanswered_request_is_only_repeated_under_its_own_id`, `does_not_send_while_another_action_started_meanwhile` |
| R15 | `success_needs_a_checkpoint_id`, `a_failure_that_flink_calls_completed_is_a_failure` |
| R16 | `tells_a_refusal_from_an_answer_that_proves_nothing`, `says_what_became_of_each_action`, `an_unknown_outcome_does_not_look_like_a_failure` |
| R17 | `quitting_with_an_open_action_takes_two_requests_and_leaves_a_trace`, smoke의 종료 확인 |

### 2단계 대응표

안전장치는 1단계의 것을 그대로 쓰므로, savepoint에서 달라지는 것만 적습니다.

| 요구사항 | 확인 |
|---|---|
| R7 | `asks_again_when_savepoints_go_elsewhere_after_the_answer` |
| R8 | `offers_a_savepoint_only_where_it_can_be_put`, `finds_the_savepoint_directory_as_flink_does`, `unreadable_checkpoint_settings_are_not_taken_for_a_value` |
| R9 | `the_menu_moves_between_actions_and_the_question_is_for_the_chosen_one` |
| R11 | `the_savepoint_question_says_where_it_goes_and_what_can_go_wrong`, `the_question_tells_of_a_savepoint_that_is_already_being_taken` |
| R12, R13 | `a_savepoint_goes_where_the_user_was_told_and_leaves_the_job_running`, smoke의 "one request for one savepoint" |
| R14 | `a_lost_savepoint_is_not_sent_again_as_a_checkpoint`, `only_the_same_action_can_be_sent_again` |
| R15 | `a_savepoint_succeeds_only_with_a_location_and_no_failure`, smoke의 "the savepoint is there" |
| R17 | `the_place_of_a_savepoint_is_left_on_the_terminal` |

### 3단계 대응표

앞 단계와 달라지는 것만 적습니다.

| 요구사항 | 확인 |
|---|---|
| R8 | `offers_a_stop_only_where_the_cluster_allows_it_and_a_savepoint_can_be_put`, `facts_are_never_guessed`, `unreadable_checkpoint_settings_are_not_taken_for_a_value` |
| R9 | `a_stop_takes_the_start_of_the_job_id_and_nothing_else`, smoke의 "yes does not stop a job" |
| R11 | `the_stop_question_says_that_the_job_ends_and_what_to_type` |
| R12, R13 | `a_stop_has_succeeded_only_once_the_job_finished`, smoke의 "one request for one stop" |
| R6, R16 | `the_state_of_another_job_under_the_same_id_proves_nothing`, `the_state_after_a_failed_stop_is_not_read_at_once` |
| R14, R17 | `a_doubt_does_not_hide_where_a_savepoint_is` |
| R15 | `a_stop_has_succeeded_only_once_the_job_finished`, `a_stop_that_ends_otherwise_is_a_failure`, smoke의 "the job has finished" |
| R16 | `the_place_of_the_savepoint_survives_a_cluster_that_shuts_down_with_the_job` |

장애를 일으켜 보고 더한 것입니다.

| 요구사항 | 확인 |
|---|---|
| R14 | `a_stop_that_waits_can_only_be_canceled` |
| R16 | `a_stop_whose_tasks_have_failed_does_not_just_run`, `a_report_outlives_a_restart_of_the_job_and_says_so` |

### 4단계 대응표

앞 단계와 달라지는 것만 적습니다.

| 요구사항 | 확인 |
|---|---|
| R7 | `a_newer_checkpoint_does_not_ask_again_but_its_loss_does`, `a_cancel_takes_the_start_of_the_job_id_and_nothing_else` |
| R8 | `offers_a_cancel_for_any_job_that_is_not_over_where_the_cluster_allows_it` |
| R9 | `a_cancel_takes_the_start_of_the_job_id_and_nothing_else`, smoke의 "yes does not cancel a job" |
| R11 | `the_cancel_question_says_what_becomes_of_the_checkpoints`, `facts_are_never_guessed`, `unreadable_checkpoint_settings_are_not_taken_for_a_value`, smoke의 "the question says that checkpoints go" |
| R12, R13 | `a_cancel_has_succeeded_only_once_the_job_is_canceled`, `a_job_that_still_runs_after_a_lost_cancel_is_no_sign_of_it`, smoke의 "one request for one cancel" |
| R14 | `losing_a_savepoint_takes_a_second_answer`, `an_unfinished_savepoint_or_stop_counts_as_one_to_lose`, `a_cancel_goes_out_beside_a_running_savepoint_and_keeps_its_report`, `a_running_action_locks_its_job`, `does_not_cancel_while_another_cancel_started_meanwhile` |
| R15 | `a_cancel_has_succeeded_only_once_the_job_is_canceled`, smoke의 취소된 job과 지워진 checkpoint 확인 |
| R16 | `a_job_that_still_runs_after_a_lost_cancel_is_no_sign_of_it`, `a_refused_repeat_of_a_lost_cancel_proves_nothing` |
| R17 | `a_cancel_goes_out_beside_a_running_savepoint_and_keeps_its_report` |

### 5단계 대응표

앞 단계와 달라지는 것만 적습니다.

| 요구사항 | 확인 |
|---|---|
| R7 | `a_changed_parallelism_asks_again`, `a_rescale_is_sent_as_typed_after_the_job_id_and_a_second_look` |
| R8 | `offers_a_rescale_only_where_it_keeps_the_state`, `reads_what_each_vertex_may_use`, smoke의 "no rescale without the Adaptive Scheduler" |
| R6 | `a_rescale_is_judged_only_by_the_very_job_and_all_its_vertices` |
| R9 | `a_rescale_is_sent_as_typed_after_the_job_id_and_a_second_look`, smoke의 "yes does not rescale a job" |
| R11 | `a_rescale_shows_the_vertices_and_then_what_it_does`, `a_savepoint_question_tells_of_a_rescale_that_is_not_over` |
| R12, R13 | `a_rescale_has_succeeded_only_once_the_job_runs_with_the_new_parallelism`, smoke의 "one request for one rescale" |
| R14 | `a_rescale_that_waits_or_is_unknown_can_be_taken_back` |
| R17 | `a_rescale_leaves_a_trace_of_what_it_asked_for` |
| R15 | `a_rescale_has_succeeded_only_once_the_job_runs_with_the_new_parallelism`, `a_rescale_that_lacks_slots_waits_and_does_not_succeed`, `a_rescale_is_judged_only_by_the_very_job_and_all_its_vertices`, smoke의 "only the chosen vertex has another parallelism" |
| R16 | `says_what_else_became_of_a_rescale`, `a_rescale_is_judged_only_by_the_very_job_and_all_its_vertices` |
| 입력과 본문 | `a_rescale_takes_only_a_parallelism_that_can_be_and_differs`, `the_body_of_a_rescale_lowers_the_least_with_the_most_and_leaves_the_rest` |

## 아직 확인하지 못한 것

- 상태 조회가 3초 늦는 이유. `web.refresh-interval`의 기본값과 같아 REST cache로 추정합니다.
- YARN에서 중지나 cancel 뒤 클러스터가 함께 내려갈 때의 응답.
- 2.1과 2.2의 쓰기 동작. smoke가 보는 checkpoint와 savepoint의 결과 말고는 재지 않았습니다.
- `CLAIM`으로 복원한 뒤 첫 checkpoint가 끝나기 전에 중지하거나 cancel하면 원래 savepoint가 지워지는지. 두 확인 창 모두
  지워질 수 있다고 알리므로 결과가 어느 쪽이든 안내는 맞습니다.
- 오래 걸리는 savepoint가 실제로 checkpoint 목록에서 밀려나는지. 가능하다고 보고 막았습니다.
- 중지가 도중에 실패해 job이 `FAILED`가 되는 조건

## 정한 것

1. 범위와 순서: 다섯 단계 모두, 위 순서대로.
2. 확인 방식: 중지, cancel, rescale은 job ID 앞 6자. checkpoint와 savepoint는 `yes`.
