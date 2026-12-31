# flinktop으로 Flink 문제 진단하기

[English](GUIDE.md)

Flink job에 문제가 생겼을 때 대응하는 사람을 위한 가이드입니다. 각 절은 증상에서 시작해
flinktop의 어느 화면을 열고 무엇을 읽을지 설명하고, 원인을 찾은 뒤 바꿔 볼 만한 Flink 설정으로
끝납니다. flinktop 실행 방법과 전체 키 목록은 [README](README.ko.md)에 있습니다.

flinktop은 `--allow-actions`로 켜지 않는 한 읽기만 합니다. 아래의 모든 설정 변경은 Flink 쪽에서 합니다. job 코드에서 바꾸거나
클러스터의 `conf/config.yaml`에서 바꾸고, 설정이 적용되는 프로세스를 재시작해야 합니다.
Flink 1.20은 `conf/flink-conf.yaml`이 있으면 그 파일만 읽으므로, 그때는 거기서 바꿉니다.
설정은 한 번에 하나씩 바꾸고, 같은 화면을 다시 보며 효과가 있었는지 확인하세요.

## 먼저 30초 점검

0. 어디를 볼지 모르겠다면 `Tab`을 눌러 **Analysis** 화면을 엽니다. 문제를 심각한 순서로 보여 주고
   무엇을 먼저 할지 알려 주며, `a`를 누르면 로그와 thread에서 원인을 찾습니다. 아래는 직접 살펴볼 때의 순서입니다.

   ![Analysis: 심각한 순서로 나온 문제와, 선택한 문제에서 먼저 할 일](docs/img/analysis.ko.png)

1. 헤더 줄을 읽습니다. `slots N/M free`로 병렬도를 늘릴 여유가 있는지 알 수 있고, job 개수로
   실패한 job이 있는지 바로 보입니다.
2. Jobs 화면에서 DIAG부터 봅니다. `●`가 붙은 job에 문제가 있습니다. 그다음 STATE를 봅니다.
   RESTARTING이나 FAILING이면 job이 지금 실패에서 회복하는 중이고, 얼마나 자주 그랬는지는
   Exceptions 절에 나옵니다. DURATION은 job을 제출한 시점부터 세며 재시작해도 초기화되지 않습니다.
3. job에서 `Enter`를 누릅니다. 먼저 graph가 열려 전체 흐름을 보여 주고 병목을 색으로 표시합니다.
   `1`로 여는 Vertices 절은 "느린가?", Checkpoints 절은 "상태가 안전하게
   저장되는가?", Exceptions 절은 "왜 실패하거나 재시작했는가?"에 답합니다.
   job이 실행 중이면 job 이름 아래 줄에 flinktop이 찾은 가장 심각한 문제가 나오고, `4`로 여는
   Diagnosis 절이 이를 설명합니다. 실패한 job이라면 실패 원인을 설명합니다. 규칙은 아래 각 절을
   따릅니다.
4. Jobs 화면에서 `Tab`을 누르면 Cluster 화면으로 갑니다. TaskManager별 CPU, heap, heartbeat로
   "문제 있는 장비가 있는가?"에 답합니다. 표 위의 줄은 가장 심각한 메모리나 heartbeat 문제를
   알려 주고, 문제가 있는 노드에는 `●`가 붙습니다. 그 노드를 선택하면 할 일을 읽을 수 있습니다.

## job이 느리거나 처리가 밀릴 때

job의 **Vertices** 절을 엽니다. 각 행은 job graph의 vertex 하나이고, 데이터가 흐르는 순서로
나열됩니다.

| 열 | flinktop에서의 의미 |
|---|---|
| BUSY | vertex가 처리에 쓰는 시간의 비율로, `busyTimeMsPerSecond`에서 계산합니다. 가장 바쁜 subtask의 값을 보여 줍니다. 뜨거운 subtask 하나만으로도 job 전체가 느려지기 때문입니다. 50%부터 노랑, 80%부터 빨강입니다. |
| BP | 다음 vertex가 데이터를 더 받지 못해 기다리는 시간의 비율로, `backPressuredTimeMsPerSecond`에서 계산합니다. 이것도 가장 나쁜 subtask의 값입니다. Flink 공식 back pressure 문서의 등급을 따라 10% 초과는 노랑, 50% 초과는 빨강입니다. |
| IN/s, OUT/s | 초당 레코드 수로, 모든 subtask의 합입니다. |
| PAR | 현재 병렬도입니다. 패널에는 Max Parallelism도 나옵니다. |

병목 찾는 법:

| 보이는 것 | 의미 | 할 일 |
|---|---|---|
| BUSY는 높고 BP는 낮은 vertex가 있고, 그 앞 vertex들의 BP가 높음 | 그 vertex가 병목입니다. 쉬지 않고 일하고 있고, 앞단이 모두 그 vertex를 기다립니다. | 그 vertex의 병렬도를 높이거나 처리 비용을 줄입니다. |
| source까지 BP가 높고 마지막 vertex의 BUSY가 높음 | sink가 병목입니다. 데이터베이스나 Kafka topic 같은 외부 시스템인 경우가 많습니다. | 외부 시스템부터 확인합니다. 외부 시스템이 쓰기를 더 받을 수 있을 때만 sink 병렬도를 높이는 효과가 있습니다. |
| 모든 vertex의 BUSY와 BP가 낮은데 source의 OUT/s가 기대보다 낮음 | job이 한계가 아닙니다. source에 읽을 데이터가 없거나 느리게 읽고 있습니다. | source를 확인합니다. Kafka partition 수와 lag, 또는 앞단 producer를 봅니다. source partition보다 병렬도가 크면 남는 subtask는 놀게 됩니다. |
| BUSY는 높은데 IN/s가 비슷한 vertex들보다 작음 | 데이터 쏠림일 가능성이 큽니다. BUSY는 가장 나쁜 subtask를 보여 주므로, 뜨거운 key 하나가 subtask 하나를 100%로 묶고 나머지는 놀 수 있습니다. | job에서 `5`를 눌러 Job 절을 열고 마지막 페이지 **Data Skew**를 봅니다. 가장 고르지 않은 vertex부터 나오고, 가장 바쁜 subtask의 레코드 수를 평균과 비교할 수 있습니다. 병렬도를 높여도 쏠림은 풀리지 않습니다. 패널이 **BackPressure**를 보여 줄 때까지 `]`를 눌러 subtask별 BUSY를 확인하고, job에서 key 분포를 고칩니다. |

아래 화면에서는 2번 vertex가 병목입니다. 쉬지 않고 일하고 있고, 앞의 source가 기다립니다.

![2번 vertex는 BUSY가 100%이고, 그 앞 1번 vertex는 BP가 높은 모습](docs/img/job-running.png)

갈래가 있는 job에서는 `g`를 눌러 graph를 봅니다. 어느 vertex들이 병목으로 이어지는지 보입니다.
병목의 카드는 테두리가 빨강이나 노랑이고, 그 병목을 기다리는 카드는 노랑입니다. 카드 사이의
선에는 레코드를 나누는 방식이 붙어 있으므로, 바쁜 vertex로 들어가는 선이 `HASH`라면 쏠림을
확인할 key가 그쪽입니다. `Enter`는 선택한 카드를 Vertices 절에서 엽니다.

### graph의 선에 붙은 이름

선에 붙은 이름은 Flink가 한 vertex의 레코드를 다음 vertex의 subtask들에 어떻게 나눠 주는지를
나타냅니다. job graph의 일부라서 job이 도는 동안 바뀌지 않고, 그래서 항상 화면에 떠 있습니다.
레코드가 흐르고 있다는 것은 선 위를 움직이는 조각이 알려 줍니다.

| 선의 표시 | Flink의 이름 | 레코드를 받는 subtask | job이 느릴 때의 의미 |
|---|---|---|---|
| `FWD` | FORWARD | 번호가 같은 subtask. 두 vertex의 병렬도가 같습니다. | 느린 subtask 하나가 바로 앞의 subtask 하나만 붙잡습니다. |
| `REBAL` | REBALANCE | 다음 vertex의 모든 subtask가 차례로 하나씩. 두 vertex의 병렬도가 다르고 job이 다른 방식을 정하지 않으면 Flink가 이 방식을 고릅니다. | 고르지 않은 입력을 고르게 펴 줍니다. 그 뒤에 쏠림이 있다면 원인은 다른 데 있습니다. |
| `RESCALE` | RESCALE | 차례로 하나씩이지만, 보내는 subtask에 딸린 일부 subtask에만. | 고르지 않은 입력이 그대로 넘어갑니다. |
| `HASH` | HASH | `keyBy`한 key가 속한 subtask. | 쏠림을 찾을 자리입니다. 레코드가 많은 key 하나가 subtask 하나를 계속 바쁘게 합니다. **Data Skew**를 여세요. |
| `BCAST` | BROADCAST | 모든 subtask. 각자 복사본을 받습니다. | 규칙이나 설정처럼 모든 subtask가 알아야 하는 작은 스트림에 쓰는 방식입니다. 큰 스트림이면 크기에 병렬도를 곱한 만큼 비용이 듭니다. |

`GLOBAL`, `SHUFFLE`, `CUSTOM` 같은 나머지 방식은 Flink가 쓰는 이름 그대로 나옵니다.

### `REBAL`은 Kafka 리밸런싱이 아닙니다

`REBAL`은 두 vertex 사이를 지나는 레코드에 대한 것입니다. Kafka source의 어느 subtask가 어느
파티션을 읽는지는 source vertex 안에서 정해지고, graph의 선에는 나타나지 않습니다.

Flink의 `KafkaSource`는 일반 Kafka consumer와 달리 파티션 배정을 consumer group에 맡기지 않습니다.
enumerator가 파티션을 source subtask에 차례로 나눠 주고, group id는 커밋하는 offset의 이름으로만
쓰입니다. 그래서 Flink job의 group에서는 Kafka 리밸런싱이 일어나지 않고, 그 때문에 멈추는 일도
없습니다.

파티션 수가 source에 주는 영향입니다.

| 파티션과 병렬도 | 일어나는 일 | flinktop에서 보이는 곳 |
|---|---|---|
| 파티션이 병렬도보다 적음 | 파티션을 받지 못한 subtask는 아무것도 읽지 않습니다. | source의 **SubTasks** 탭에서 REC OUT이 0에 머무는 subtask. |
| 파티션이 병렬도보다 많음 | 한 subtask가 여러 파티션을 읽습니다. 파티션마다 크기가 다르면 subtask 사이가 고르지 않게 됩니다. | **Data Skew**와 source의 SubTasks 탭. source 뒤에 `REBAL`이 있으면 다음 vertex에는 고르게 펴서 넘깁니다. |
| job이 도는 중에 파티션이 늘어남 | source가 `partition.discovery.interval.ms` 간격으로 새 파티션을 찾습니다. Flink의 Kafka connector 문서에 적힌 기본값은 5분입니다. 새 파티션만 나눠 주고 나머지 배정은 그대로 둡니다. | source의 **Metrics** 탭. `partition currentOffset`으로 거르면 새 파티션마다 행이 생깁니다. |

어느 subtask가 어느 파티션을 읽는지 보여 주는 화면은 flinktop에 없습니다. source가 읽는 파티션은
Metrics 탭에서 볼 수 있습니다. `/`를 누르고 `partition currentOffset`을 입력하면 파티션마다 읽은
위치가, `partition committedOffset`을 입력하면 마지막으로 커밋한 위치가 나옵니다.

병목이 무엇을 하느라 바쁜지 보려면 Analysis 화면에서 그 문제를 선택하고 `a`를 누릅니다. 가장
바쁜 subtask의 thread가 계산 중인지, 외부 시스템 같은 것을 기다리는지 알려 주고, 찾을 수 있으면 코드의 줄도 보여
줍니다.

![결과: job 코드의 어느 줄에서 기다리는지 표시](docs/img/investigation.png)

subtask 단위의 질문은 vertex 표 아래 패널이 답합니다. `[`와 `]`로 선택한 vertex의 탭을
전환합니다.

| 탭 | 답하는 질문 |
|---|---|
| SubTasks | 어느 subtask가 레코드와 바이트를 얼마나 처리했고, 어느 host에서 몇 번째 attempt로 도는가. attempt 번호는 `Source (1/2)#0`의 `#0`처럼 Flink task 이름에 나오는 번호입니다. |
| Attempts | subtask가 재시작했는가. 이전 시도가 언제 시작해 얼마나, 어느 host에서 돌았는지 최근 32개까지 보여 줍니다. 늘 같은 host에서 끝났다면 그 장비를 의심하세요. |
| TaskManagers | 어느 TaskManager가 이 vertex의 subtask를 몇 개 실행하는가. 트래픽은 합계입니다. TASKMANAGER 열은 Cluster 화면에 나오는 id이고, 거기서 log를 엽니다. |
| BackPressure | 어느 subtask가 뜨거운가. subtask별 back pressure, idle, busy 비율과 Flink가 매긴 등급입니다. 실행 중이 아닌 vertex는 Flink에 표본이 없습니다. |
| Watermarks | event time이 전진하는가. watermark가 가장 낮은 subtask, 또는 다른 subtask에는 있는데 아직 받지 못한 subtask에 표시가 붙습니다. 이 subtask가 이 vertex를 읽는 쪽의 event time을 붙잡습니다. source는 입력 watermark가 없어 탭이 비어 있습니다. |
| Accumulators | vertex 전체와 subtask별 user accumulator입니다. |
| Timeline | 각 subtask가 언제 어느 상태에 들어갔는지를 막대로, CREATED부터 RUNNING까지 걸린 시간을 숫자로 보여 줍니다. |
| Metrics | 지표가 시간에 따라 어떻게 변하는가. 예를 들어 `pendingRecords`는 Kafka source가 얼마나 밀렸는지 보여 줍니다. `/`를 누르고 이름에 든 단어를 입력하면, 그 단어가 모두 든 지표가 입력하는 동안 바로 나옵니다. MAX는 가장 높은 subtask의 값, SUM은 모두 더한 값입니다. `m`을 누르면 job 코드에서 직접 등록한 커스텀 메트릭이, 한 번 더 누르면 모든 지표가 나옵니다. Flink는 이를 따로 표시하지 않아 flinktop이 아는 Flink의 이름을 뺀 것이므로, 흔하지 않은 connector의 메트릭이 섞일 수 있고, 직접 등록했더라도 Flink와 이름이 같으면 빠집니다. 시간, 비율, `...Rate`처럼 더하면 뜻이 없는 것으로 보이는 이름이면 SUM은 `-`입니다. 초당 건수는 더합니다. HISTORY에는 Flink가 값을 모을 때마다, 기본 10초에 한 번 막대가 하나씩 늘고, RANGE는 그 막대들의 가장 낮은 값과 높은 값입니다. 늘기만 하는 카운터는 초당 증가량으로 그리고 `/s`를 붙입니다. 처음 나오기까지 20초쯤 걸립니다. |
| FlameGraph | 바쁜 vertex를 바쁘게 하는 코드는 무엇인가. 가장 긴 막대를 따라 내려가 굵은 행을 찾으세요. 직접 작성한 코드입니다. |

![Metrics 탭에서 m을 누른 모습: job이 직접 등록한 메트릭 네 개와 그 변화](docs/img/metrics.png)

병렬도를 높이기 전에 flinktop에 나오는 두 가지 한계를 확인하세요.

- **헤더의 free slots**: job은 클러스터에 남은 slot보다 많이 쓸 수 없습니다.
- **vertex 패널의 Max Parallelism**: 병렬도는 이 값을 넘을 수 없습니다. 나중에 max parallelism을
  바꾸면 기존 savepoint에서 keyed state를 복원할 수 없게 됩니다.

검토할 설정:

| 설정 | 언제 |
|---|---|
| `parallelism.default`, 또는 코드에서 operator의 `setParallelism` | 병목 vertex에 병렬 인스턴스가 더 필요할 때 |
| `taskmanager.numberOfTaskSlots`, 또는 TaskManager 추가 | 헤더에 남은 slot이 없을 때. TaskManager당 slot을 늘리면 메모리와 CPU를 나눠 쓰므로, 먼저 Cluster 화면의 CPU 열을 확인하세요. |
| `pipeline.max-parallelism` | job의 첫 savepoint 전에, 앞으로의 증설을 감안해 넉넉하게 한 번 정합니다. |
| `taskmanager.network.memory.buffer-debloat.enabled` | back pressure 때문에 전송 중인 buffer가 많아 체크포인트가 느릴 때. 다음 절을 보세요. |

## 체크포인트가 실패하거나 오래 걸릴 때

job의 **Checkpoints** 절을 엽니다. 위쪽 요약에는 완료와 실패 횟수, 설정된 주기와 timeout,
unaligned 체크포인트 사용 여부, 허용 실패 횟수, 평균과 최대 소요 시간과 크기가 나옵니다.
아래 표는 최근 체크포인트 목록이고, 실패한 행을 선택하면 패널에서 실패 메시지를 읽을 수 있습니다.

느리거나 실패한 체크포인트에서 `Enter`를 누르면 어디서 시간이 걸렸는지 볼 수 있습니다.

- **ACKED**가 빨간 operator는 체크포인트가 끝내 응답을 받지 못한 곳입니다. 시간이 만료된
  경우라면 목록에서 가장 위에 있는 빨간 operator에서 barrier가 막힌 것이니, 그 vertex의 BUSY와 BP를
  확인하세요. 다른 이유로 실패했다면 실패 메시지와 그 TaskManager의 log를 보는 편이 낫습니다.
- **DELAY**는 subtask가 첫 barrier를 기다린 시간입니다. DURATION의 대부분을 차지하면
  이 operator가 snapshot을 만들기 전에 시간이 걸린 것입니다. barrier가 쌓인 레코드 뒤에서 기다렸거나,
  앞단 operator가 barrier를 늦게 넘긴 경우입니다.
- **ALIGN**은 나머지 입력의 barrier를 기다린 시간이고, **SYNC**와 **ASYNC**는 snapshot을 만들고
  저장한 시간입니다. ASYNC가 길고 SIZE가 크면 state 크기나 느린 저장소를 의심하세요.

![실패한 체크포인트: 2번과 3번 vertex가 끝내 응답하지 않은 모습](docs/img/checkpoint.png)

Flink는 최근 `web.checkpoints.history`개의 체크포인트만 보관하며 기본값은 10입니다. flinktop은 열어 둔
체크포인트에서 이미 읽은 내용을 유지하지만, Flink가 지운 뒤에는 더 읽어 올 수 없습니다.

| 보이는 것 | 의미 | 할 일 |
|---|---|---|
| 실패 메시지에 체크포인트가 만료되었다고 나오고, 최대 소요 시간이 timeout에 가까움 | 체크포인트가 제시간에 끝나지 못했습니다. back pressure가 있으면 barrier가 쌓인 데이터 뒤에서 기다립니다. | 앞 절의 방법으로 back pressure부터 해결합니다. 그다음 unaligned 체크포인트나 더 긴 timeout을 검토합니다. |
| Vertices 절의 BP와 함께 소요 시간이 늘어남 | 같은 원인입니다. 전송 중인 데이터 뒤에 막힌 barrier를 정렬하느라 기다립니다. | `execution.checkpointing.unaligned.enabled: true`로 barrier가 데이터를 앞질러 가게 합니다. `execution.checkpointing.aligned-checkpoint-timeout`을 함께 쓰면 처음에는 aligned로 시작하고, 정렬이 그 시간보다 오래 걸릴 때만 unaligned로 바뀝니다. unaligned 체크포인트는 exactly once 모드이고 동시 체크포인트가 1개일 때만 쓸 수 있습니다. |
| 체크포인트마다 크기가 꾸준히 커짐 | state가 계속 늘고 있습니다. 대개 key가 정리되지 않는 경우입니다. | job 코드에 state TTL을 추가합니다. state가 크면 RocksDB와 incremental 체크포인트를 써서 바뀐 부분만 올리게 합니다. 실행 중인 job의 state backend는 canonical 형식의 savepoint에서 복원해야만 바꿀 수 있고, `flink savepoint`는 기본으로 이 형식을 씁니다. RocksDB는 heap보다 state를 읽고 쓰는 속도가 느립니다. |
| 체크포인트가 끝나자마자 다음이 시작되고 job이 느려짐 | 주기가 체크포인트 소요 시간보다 짧아서 job이 계속 체크포인트만 하고 있습니다. | `execution.checkpointing.interval`을 늘리거나, `execution.checkpointing.min-pause`로 체크포인트 사이에 일할 시간을 줍니다. |
| 체크포인트가 몇 번 실패한 뒤 job이 재시작함 | 요약의 `tolerable failures`보다 많이 실패했습니다. | 위의 원인을 고칩니다. `execution.checkpointing.tolerable-failed-checkpoints`를 늘리는 것은 문제를 가릴 뿐입니다. |

검토할 설정:

| 설정 | 효과 |
|---|---|
| `execution.checkpointing.interval` | 체크포인트 사이의 시간 |
| `execution.checkpointing.timeout` | 체크포인트가 실패로 처리되기까지 걸려도 되는 시간 |
| `execution.checkpointing.min-pause` | 한 체크포인트가 끝난 뒤 다음 체크포인트를 시작하기까지의 최소 간격 |
| `execution.checkpointing.unaligned.enabled` | unaligned 체크포인트. back pressure에서도 빠르지만 전송 중인 데이터까지 저장합니다. |
| `execution.checkpointing.aligned-checkpoint-timeout` | aligned로 시작하고, 이 시간이 지나면 unaligned로 바꿉니다. unaligned 체크포인트를 켰을 때만 적용됩니다. |
| `state.backend.type: rocksdb`와 `execution.checkpointing.incremental: true` | state를 heap 대신 디스크에 두고, 체크포인트에서 바뀐 부분만 올립니다. canonical savepoint를 거쳐 바꿉니다. |
| `taskmanager.network.memory.buffer-debloat.enabled` | back pressure가 있을 때 전송 중인 buffer를 줄여, aligned 체크포인트가 기다릴 데이터를 줄입니다. |

## job이 실패하거나 재시작을 반복할 때

job의 **Exceptions** 절을 엽니다. 실패가 최신순으로 나오고, 각 실패가 일어난 task와
TaskManager도 함께 나옵니다. 행을 선택하면 전체 stack trace, failure label, 그리고 같은 시점에
함께 실패한 다른 task가 노란색으로 나옵니다.

![재시작할 때마다 반복되는 같은 실패와 stack trace](docs/img/exceptions.png)

1. 첫 exception과 stack trace를 읽습니다. 근본 원인은 보통 맨 아래 마지막 `Caused by`에 있습니다.
2. LOCATION을 확인합니다. 실패가 늘 같은 TaskManager에서 난다면 job보다 그 장비를 의심해야
   합니다. Cluster 화면에서 그 TaskManager를 확인하세요. Adaptive Scheduler를 쓰면 어디서 실패했는지
   Flink가 알려 주지 않을 수 있습니다. 그때는 TASK가 `(global failure)`, LOCATION이 `-`로 나오므로 stack
   trace를 보고 판단합니다.
3. 그 TaskManager의 **Log** 탭을 열고 `/`를 눌러 exception의 클래스 이름이나 `ERROR`를 검색하면,
   실패 직전에 무슨 일이 있었는지 볼 수 있습니다.

| stack trace의 exception | 가능한 원인 | 바꿀 설정 |
|---|---|---|
| `OutOfMemoryError: Java heap space` | job의 객체나 state에 비해 task heap이 작습니다. | `taskmanager.memory.task.heap.size`, 또는 전체를 키우는 `taskmanager.memory.process.size` |
| `OutOfMemoryError: Metaspace` | 로드된 클래스가 너무 많습니다. session 클러스터에서 재시작이나 job 제출이 반복된 뒤에 자주 생깁니다. | `taskmanager.memory.jvm-metaspace.size` |
| `OutOfMemoryError: Direct buffer memory` | 사용자 코드나 connector가 예약된 것보다 많은 direct memory를 씁니다. | `taskmanager.memory.task.off-heap.size` |
| `Insufficient number of network buffers` | 채널 수에 비해 network memory가 부족합니다. 병렬도를 높인 뒤에 흔히 생깁니다. | `taskmanager.memory.network.fraction`, `taskmanager.memory.network.min`, `taskmanager.memory.network.max` |
| `OutOfMemoryError: unable to create native thread` | 장비나 container의 프로세스 한도에 닿았습니다. client를 계속 새로 만들고 닫지 않는 경우가 많습니다. | Flink 설정으로는 풀리지 않습니다. client를 닫거나 `ulimit -u` 같은 한도를 늘립니다. |
| `NoResourceAvailableException` | job에 필요한 만큼 남은 slot이 없습니다. TaskManager가 사라진 뒤에 생기기도 합니다. | TaskManager를 복구하거나 추가합니다. 또는 병렬도를 낮춥니다. |
| 외부 시스템의 연결 오류나 timeout | source나 sink 시스템을 쓸 수 없었습니다. | 외부 시스템을 고칩니다. backoff가 있는 restart strategy는 외부 시스템이 회복할 시간을 줍니다. |
| 재시작할 때마다 곧바로 같은 exception | 재시작으로는 고쳐지지 않는 잘못된 레코드나 설정입니다. | job이나 입력을 고칩니다. 재시작은 도움이 되지 않습니다. |

restart strategy는 실패한 job을 얼마나 자주, 얼마나 빨리 재시작할지 정합니다. checkpointing이
켜져 있고 strategy를 설정하지 않았다면 Flink는 이미 `exponential-delay`를 씁니다. 실패할 때마다
더 오래 기다려서 불안정한 외부 시스템에 부담을 덜 주는 방식입니다. 최대 대기 시간은
`restart-strategy.exponential-delay.max-backoff`로 제한합니다. checkpointing이 꺼져 있으면 기본값은
재시작하지 않는 것입니다.

## TaskManager의 메모리가 부족하거나 프로세스가 죽을 때

**Cluster** 화면을 엽니다.

| 보이는 것 | 의미 | 할 일 |
|---|---|---|
| HEAP이 90% 안팎에서 내려오지 않음 | heap이 작아서 garbage collection이 충분히 비우지 못합니다. heap OOM으로 이어질 수 있습니다. | `taskmanager.memory.task.heap.size`나 `taskmanager.memory.process.size`를 늘립니다. |
| HEAP이 톱니 모양으로 오르내림 | 정상적인 garbage collection입니다. | 할 일이 없습니다. |
| MANAGED MEMORY가 큰 전체 용량 중 `0 B` 사용 | job이 managed memory를 쓰지 않습니다. hashmap state backend를 쓰는 streaming job은 거의 쓰지 않습니다. | `taskmanager.memory.managed.fraction`을 줄입니다. `taskmanager.memory.task.heap.size`를 설정하지 않았다면 줄인 만큼이 hashmap state가 있는 task heap으로 가고, 설정했다면 대신 전체 Flink 메모리가 줄어듭니다. batch job과 Python 함수도 managed memory를 씁니다. RocksDB를 쓴다면 cache와 write buffer에 managed memory를 쓰므로 그대로 둡니다. |
| TaskManager가 사라졌다가 새 id로 돌아오고, log에 Java OOM이 없음 | 운영체제나 container runtime이 메모리 한도를 넘었다는 이유로 프로세스를 죽였습니다. 대개 heap 밖의 native memory 때문입니다. | `taskmanager.memory.jvm-overhead.fraction`이나 `taskmanager.memory.jvm-overhead.max`를 늘리거나, container 메모리를 늘리고 `taskmanager.memory.process.size`도 맞춰 늘립니다. |
| 한 TaskManager만 CPU가 100%에 가깝고 나머지는 한가함 | 가장 바쁜 subtask가 그 slot에서 돌거나, 쏠린 데이터가 그쪽으로 갑니다. | Vertices 절과 비교하고, 위의 데이터 쏠림 행을 참고합니다. |

노드에서 `Enter`를 누르고 **Metrics** 탭을 열면 자세한 수치를 볼 수 있습니다. Garbage collection의
LOAD는 전체 시간 중 garbage collection에 쓴 비율입니다. heap이 가득 찬 채로 LOAD가 몇 퍼센트를 넘으면
job이 느려집니다. Direct와 Network 메모리는 heap 밖에서 어느 부분이 커지는지 구분할 때 봅니다.

TaskManager를 선택하면 아래 패널에 Flink가 메모리를 어떻게 나눴는지 나옵니다. framework와
task heap, off-heap, network, managed, metaspace, overhead입니다. `taskmanager.memory.process.size`를
바꾼 뒤 각 영역이 실제로 얼마나 받았는지 여기서 확인하세요.

## TaskManager가 사라지거나 heartbeat가 늦을 때

**Cluster** 화면의 HEARTBEAT는 각 TaskManager가 마지막으로 보고한 뒤 지난 시간입니다.
보통은 `heartbeat.interval` 한 번 안쪽에 머뭅니다.

1. 한 TaskManager의 HEARTBEAT가 계속 늘어나면 그 프로세스가 멈췄거나 연결이 끊긴 것입니다.
   긴 garbage collection 정지가 흔한 원인이므로 HEAP부터 확인하세요.
2. 그 TaskManager의 **Log** 탭에서 `heartbeat`나 `timed out`을 검색합니다. JobManager log에서
   같은 검색을 하면 JobManager가 언제 그 TaskManager를 포기했는지 보입니다.
3. 원인이 긴 garbage collection이라면 메모리부터 고칩니다. `heartbeat.timeout`을 늘리면 실제로
   죽은 TaskManager를 알아채는 데 더 오래 걸릴 뿐입니다.

## job이 돌지만 진행이 없을 때

job이 RUNNING인데 Vertices 절의 IN/s와 OUT/s가 0에 머물거나, 체크포인트가 끝나지 않는 경우입니다.

흐름이 어디서 멈췄는지는 graph에서 보입니다. 선 위의 조각은 앞 vertex에서 레코드가 나가는 동안에만
움직입니다. source에서부터 선을 따라가 조각이 없는 첫 선을 찾으세요. `f`로 흐름 표시를 꺼 둔
경우는 예외입니다.

1. Cluster 화면에서 멈춘 vertex가 도는 TaskManager를 열고 **Thread Dump** 탭으로 갑니다.
2. `/`를 누르고 vertex 이름을 검색합니다. task thread는 vertex 이름 뒤에 `(1/2)#0`처럼 subtask
   번호와 병렬도, 시도 번호가 붙은 이름을 씁니다.
3. 그 thread의 상태와 맨 위 frame을 읽습니다.
   - 내 코드에서 `RUNNABLE`: 코드가 일하는 중입니다. 무한 루프나 느린 호출일 수 있습니다.
   - lock에서 `BLOCKED`나 `WAITING`: 다른 thread가 lock을 잡고 있습니다. dump에서 lock 주소를
     검색해 잡고 있는 thread를 찾으세요.
   - `TaskMailboxImpl.take`에서 `WAITING`: task가 지금 할 일이 없습니다. 그 vertex의 BP가 높으면
     다운스트림에 자리가 나기를 기다리는 것이니 다음 vertex를 보세요. 그렇지 않으면 업스트림의
     입력을 기다리는 중입니다.
   - `LocalBufferPool`에서 `WAITING`: network buffer를 기다리는 중이며, 이것도 다운스트림에서 온
     back pressure입니다.
   - client 라이브러리에서 `WAITING`이나 `TIMED_WAITING`: 외부 시스템을 기다리는 중입니다.
4. 몇 초 뒤 `r`을 눌러 dump를 한 번 더 받습니다. 두 dump 사이에 바뀌지 않은 frame이 thread가
   멈춘 위치입니다.

## Log 탭이 비어 있거나 파일이 없다고 나올 때

Flink는 log를 파일로 쓸 때만 log 파일을 제공합니다. 많은 container 환경은 console에만 log를
쓰고, 이때 Log List는 비어 있고 Log 탭은 HTTP 404나 500으로 응답합니다. flinktop은 이 경우 오류
대신 안내를 보여 줍니다. 이런 log는 console 출력이 가는 곳에서 읽으세요.

```bash
docker logs <container>
kubectl logs <pod>
```

flinktop에서도 log를 보려면 Flink의 log4j가 log 디렉터리의 파일에도 쓰도록 설정하세요.

## flinktop이 아직 보여 주지 않는 것

flinktop은 Web Dashboard의 읽기 전용 화면 중 두 가지를 뺀 나머지를 다룹니다. job 전체의 timeline은 vertex별
timeline으로 나누어 보여 주고, HTML 페이지인 profiler 결과 파일은 볼 수 없습니다. 클러스터를 바꾸는 작업은
[체크포인트 실행, savepoint 생성, 병렬도 변경, job 중지와 취소](README.ko.md#작업)만 할 수 있습니다. 다음 계획은 [로드맵](ROADMAP.md)에 있습니다.
