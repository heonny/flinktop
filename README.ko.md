# flinktop

[English](README.md)

[![Release](https://img.shields.io/github/v/release/heonny/flinktop)](https://github.com/heonny/flinktop/releases/latest)
[![CI](https://github.com/heonny/flinktop/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/heonny/flinktop/actions/workflows/ci.yml)
[![Coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/heonny/flinktop/badges/coverage.json)](https://github.com/heonny/flinktop/actions/workflows/ci.yml)
[![License](https://img.shields.io/github/license/heonny/flinktop)](LICENSE)

Apache Flink 클러스터를 위한 터미널 UI입니다. Web Dashboard가 보여 주는 정보에 더해, 어디를 먼저
보고 어떤 설정을 검토할지 알려 줍니다.

![Jobs 화면: DIAG 열이 병목과 재시작을 반복하는 job을 표시한 모습](docs/img/jobs.png)

![Analysis 화면: 모든 job의 문제와, 선택한 문제에서 먼저 할 일](docs/img/analysis.ko.png)

노트북에서 JobManager 웹 포트에 접근할 수 없는 현장 유지보수를 위해 만들었습니다. 클러스터
노드에 SSH로 접속해 그곳에서 `flinktop`을 실행하면 됩니다. 단일 바이너리이고, Web Dashboard와 같은
REST API를 읽습니다. [`--allow-actions`](#작업)로 켜지 않는 한 읽기만 하고
클러스터를 바꾸지 않습니다. 지정한 주소와 그 주소가 redirect하는 곳에만 연결하며, 환경 변수에 프록시가
있으면 거쳐 갑니다.

- **Jobs:** vertex별 busy 시간, back pressure, 처리량과 subtask별 상세, 체크포인트, exception
- **Cluster:** 노드별 CPU, heap, managed memory, heartbeat와 log, stdout, thread dump
- **Analysis:** 모든 job과 노드의 문제를 심각한 순서로 모아, 어떤 영향이 있고 무엇을 먼저 해야 하는지
  쉬운 말로 표시. flinktop을 켜는 순간부터 확인합니다.
- **진단:** 병목, 체크포인트 실패, `OutOfMemoryError` 종류, 재시작 반복, 사라진 TaskManager를 찾아
  근거와 할 일, 검토할 설정의 현재 값을 함께 표시

job이 느리거나 실패하거나 메모리가 부족할 때는 [문제 진단 가이드](GUIDE.ko.md)를 보세요. 증상에서
시작해 원인을 찾아갑니다.

## 요구 사항

- Flink 1.20 이상. CI가 1.20, 2.0, 2.1, 2.2, 2.3에서 모든 화면을 열어 확인합니다.
- Kubernetes에서는 Flink 2.3 테스트 클러스터로만 확인했고, 운영 환경에서는 써 보지 않았습니다.
- JobManager의 REST endpoint에 HTTP나 [HTTPS](#https)로 접근할 수 있어야 합니다. Flink 앞단의 프록시가
  요구하는 사용자 이름과 비밀번호 인증은 지원하지 않습니다.

## 설치

Linux나 Apple silicon Mac에서는 Homebrew로 설치할 수 있습니다.

```bash
brew install heonny/tap/flinktop
```

직접 받으려면 [최신 릴리즈](https://github.com/heonny/flinktop/releases/latest)에서 플랫폼에 맞는 파일을 받으세요.

| 플랫폼 | 파일 이름의 끝부분 |
|---|---|
| Linux x86_64 | `x86_64-unknown-linux-musl.tar.gz` |
| Linux arm64 | `aarch64-unknown-linux-musl.tar.gz` |
| Apple silicon macOS | `aarch64-apple-darwin.tar.gz` |
| Windows x86_64 | `x86_64-pc-windows-msvc.zip` |

Linux 바이너리는 정적으로 링크되어 따로 설치할 것이 없습니다. 인터넷이 끊긴 서버에는 `scp`로 파일만
복사하면 됩니다. 릴리즈마다 `SHA256SUMS` 파일이 있습니다. Linux에서 파일을 검증하고 푸는 방법입니다.

```bash
sha256sum --check --ignore-missing SHA256SUMS
tar -xzf flinktop-*-x86_64-unknown-linux-musl.tar.gz
```

압축을 풀면 파일과 이름이 같은 디렉터리가 생기고, 그 안에 `flinktop`과 이 README, 문제 진단 가이드가
들어 있습니다. 거기서 `flinktop`을 실행하거나 `PATH`에 있는 디렉터리로 복사하세요.

Rust 1.88 이상과 C 컴파일러가 있으면 직접 빌드할 수도 있습니다. Intel Mac용 파일과 Homebrew
formula는 없으므로 Intel Mac에서는 이 방법을 씁니다.

```bash
cargo install --locked --git https://github.com/heonny/flinktop
```

올릴 때는 `brew upgrade flinktop`을 실행하거나, 새 릴리즈의 파일을 받거나, `cargo install` 명령을
다시 실행합니다. `flinktop --version`으로 실행 중인 버전을, [변경 이력](CHANGELOG.md)에서 바뀐 점을
확인하세요. 1.0 전에는 릴리즈에서 키와 옵션이 바뀔 수 있습니다.

## 사용법

```bash
flinktop                                  # http://localhost:8081, 2초마다 갱신
flinktop --url http://jobmanager:8081 --interval 5
flinktop --lang ko                        # 진단을 한국어로 표시
```

`-u`와 `-i`는 `--url`과 `--interval`의 줄임입니다. 모든 옵션은 `flinktop --help`에 나옵니다.

`ALL_PROXY`, `HTTPS_PROXY`, `HTTP_PROXY`에 프록시가 있으면 `localhost`도 그 프록시를 거쳐 읽습니다.
`NO_PROXY`에 적은 호스트는 제외합니다.

### HTTPS

`security.ssl.rest.enabled`를 켠 클러스터에는 클러스터 인증서에 서명한 CA 인증서를 PEM 형식으로 넘깁니다.
클라이언트까지 인증하는 클러스터라면 내 인증서와 키도 필요합니다.

```bash
flinktop --url https://jobmanager:8081 --ca-cert ca.pem
flinktop --url https://jobmanager:8081 --ca-cert ca.pem --client-cert me.pem --client-key me.key
```

`--insecure`는 어떤 인증서든 받아들입니다. 나와 클러스터 사이에 아무도 끼어들 수 없는 곳에서만 쓰세요.

### 작업

flinktop에서 체크포인트를 실행하고, savepoint를 만들고, 실행 중인 job의 병렬도를 바꾸고, savepoint를 남기며 job을 중지하거나 savepoint 없이 취소할 수 있습니다. 평소에는 꺼져 있고, 주소와 함께 직접 켜야 합니다.

```bash
flinktop --url http://jobmanager:8081 --allow-actions
```

켜면 맨 위 줄에 `ACTIONS ON`이 나옵니다. job을 열고 `x`를 누른 뒤 `j`와 `k`로 고르세요.
클러스터와 job, 일어날 수 있는 일을 먼저 보여 주고, `yes`를 입력해야 요청을 보냅니다. 병렬도를 바꾸거나 job을 중지, 취소하려면 job id 앞
6자를 입력해야 합니다. application mode에서처럼 앞 6자가 모두 `0`이면 job 이름을 입력합니다.

![x를 눌러 연 job의 작업 목록](docs/img/actions.png)

- 붙여넣은 답은 받지 않습니다. 한꺼번에 들어온 키는 버리고 직접 입력하라고 알립니다.
- 요청을 스스로 다시 보내지 않습니다. 응답을 받지 못하면 `unknown`으로 표시하고, 보내기 전에 정한 id로 결과를 계속
  조회합니다. 결과를 알 때까지는 `x`에서 같은 요청을 같은 id로 다시 보낼 수 있습니다. 취소와
  병렬도 변경에는 id가 없으므로 job을 보고 확인하고, 결과를 모르는 동안에도 `x`에서 모든 작업을 고를 수 있습니다.
- 작업이 끝나기 전에는 flinktop에서 같은 job에 다른 작업을 시작할 수 없습니다. 취소만 예외입니다.
  약 100초가 지나도 끝나지 않았거나 결과를 모르는 병렬도 변경은 다른 작업을 막지 않습니다.
- 종료하면 보낸 작업의 job, id, 결과를 터미널에 출력합니다. flinktop을 종료해도 작업은 멈추지 않습니다.
- 이 요청에는 환경 변수로 설정한 proxy를 쓰지 않습니다.

체크포인트는 job의 I/O를 쓰고, 실패를 허용하지 않는 job은 체크포인트가 실패하면 재시작합니다. 그런 job이면
확인 창에서 알려 줍니다.

savepoint는 클러스터에 설정된 경로에 canonical 형식으로 저장합니다. 경로는
`execution.checkpointing.savepoint-dir`이나 예전 이름인 `state.savepoints.dir`에서 읽고, 둘 다 없으면 만들 수
없습니다. `CLAIM` 방식으로 복원한 job이 없는 한 Flink는 savepoint를 지우지 않습니다. savepoint가 실패하면 job이 재시작하거나 실패할 수 있습니다. Flink
2.0과 2.1은 state를 이 형식으로 쓸 수 없는 job을 재시작하며, 예제인 `StateMachineExample`도 그렇습니다.

병렬도는 Adaptive Scheduler를 쓰는 클러스터에서만 바꿀 수 있습니다. 바꿀 vertex에 새 병렬도를 입력하면 나머지는 그대로
둡니다. job은 마지막 체크포인트에서 다시 시작하므로, exactly-once가 아닌 출력은 두 번 나올 수 있습니다. 체크포인트가 꺼진
job은 상태를 잃게 되므로 제공하지 않습니다. 입력한 숫자는 Flink가 쓸 수 있는 최댓값입니다. slot이 모자라면 그보다 적게
쓰고, 다음 체크포인트까지 기다리기도 합니다. job이 입력한 병렬도로 실행되어야 성공으로 표시합니다. 약 100초가
지나도 그렇지 않으면 어디까지 됐는지 보여 주고, 그때부터 다른 병렬도를 다시 요청할 수 있습니다.

중지는 이런 savepoint를 만든 뒤 job을 끝냅니다. 끝난 job은 저절로 다시 시작하지 않습니다. savepoint가 있고 job이
끝난 것까지 확인해야 성공으로 표시합니다. application mode의 클러스터는 job과 함께 내려가므로 savepoint만 확인될
수 있습니다. 이때는 savepoint 위치와 함께 job이 끝난 것은 보지 못했다고 표시합니다. `web.cancel.enable: false`인
클러스터에서는 중지도 취소도 하지 않습니다.

취소는 savepoint 없이 job을 바로 끝냅니다. job이 `RETAIN_ON_CANCELLATION`으로 설정되지 않았다면 Flink가 체크포인트를
지우므로 상태를 잃습니다. 확인 창에서 지워지는지와 마지막 체크포인트가 얼마나 지난 것인지 알려 줍니다. savepoint를 만드는
중일 수 있으면 취소로 그것도 잃으므로, 한 번 더 묻고 `lose it`을 입력받습니다. job이 `CANCELED`가 되어야 성공으로
표시합니다. 이를 보기 전에 클러스터가 함께 내려가면 `unknown`으로 남습니다.

### 키

| 키 | 동작 |
|---|---|
| `j` / `↓`, `k` / `↑` | 선택 이동, 또는 텍스트 한 줄 스크롤 |
| `Enter` / `l` / `→` | 선택한 job, 문제, 체크포인트, 노드, log 파일 열기. job graph의 카드에서 `Enter`는 선택한 vertex를 Vertices 절에서 열기 |
| `a` | Analysis 화면에서 선택한 문제의 원인 찾기 |
| `Tab` | Jobs, Cluster, Analysis 화면, job의 절, 노드의 탭 사이 전환 |
| `Shift+Tab` | 이전 화면이나 job의 이전 절로 이동 |
| `1`부터 `7` | 번호로 job의 절이나 노드의 탭으로 바로 이동 |
| `[` / `]` | vertex 표 아래 패널의 탭 전환, 또는 Checkpoints와 Job 절의 페이지 전환 |
| `PageUp` / `PageDown` | 표 아래 패널이나 Diagnosis 절 스크롤, 또는 텍스트 한 페이지 이동. 노드 화면 텍스트에서는 `Space`로도 한 페이지 내려감 |
| `g` / `Home`, `G` / `End` | 노드 화면 텍스트의 맨 위 또는 맨 끝으로 이동 |
| `g` | job에서 선택한 vertex에 맞춰 graph 열기 |
| `h` `j` `k` `l` / 화살표 | job graph의 카드에서 위아래 카드로 이동, 또는 선을 따라 앞뒤 vertex로 이동 |
| `/`, `n` / `N` | 노드 화면 텍스트 검색. ASCII 영문자는 대소문자를 구분하지 않으며, 다음이나 이전 결과로 이동 |
| `/`, `m` | vertex 패널에서 Metrics 탭을 이름의 단어로 거르기. `m`은 Metrics 탭에서 자주 보는 지표, 커스텀 메트릭, 전체를 차례로 보기, FlameGraph 탭에서 모드 바꾸기, job graph에서 카드와 목록 전환 |
| `x` | `--allow-actions`로 켰을 때 job에서 작업 메뉴 열기 |
| `f` | log 따라가기. 갱신 주기마다 다시 읽고 끝에 머무름. job graph의 카드에서는 선 위의 흐름을 멈추거나 다시 시작 |
| `Esc` / `h` / `←` / `Backspace` | 한 단계 뒤로. `Esc`는 검색이나 원인 찾기를 먼저 끝내고, Metrics 탭에서는 자주 보는 지표로 먼저 돌아가며, job 목록에서는 종료. job graph의 카드에서 `h`와 `←`는 카드 이동 |
| `r` | 지금 갱신. 몇 초 동안 재사용하던 데이터도 다시 읽음. 노드 화면에서는 열린 탭을 다시 읽음 |
| `M` | 마우스를 터미널에 돌려주거나 다시 받기 |
| `q` | 종료. 끝나지 않은 작업이 있으면 한 번 더 눌러야 함 |
| `Ctrl-C` | 어디서든 바로 종료 |

필터, 검색어, 작업 확인 창에 입력하는 동안에는 글자 키가 글자로 들어가고, `Esc`는 입력을 끝내거나 창을
닫습니다.

### 마우스

| 마우스 | 동작 |
|---|---|
| 탭 클릭 | 그 화면, job의 절, 노드의 탭, 패널의 탭이나 페이지로 이동. Metrics 탭에서는 패널 아래의 선택 항목과 filter도 같은 방식 |
| 행, job graph의 카드, Map의 점 클릭 | 선택. 선택된 것을 다시 클릭하면 `Enter`처럼 열기 |
| 휠 | 표나 graph의 카드 위에서는 선택 이동. 패널이나 텍스트 위에서는 세 줄씩 스크롤 |

작업 메뉴와 확인 질문은 키로만 답합니다. 손이 미끄러져 클러스터를 바꾸는 일을 막기 위해서입니다.
flinktop이 실행되는 동안에는 터미널이 마우스를 flinktop에 넘깁니다. `M`을 누르면 마우스를 터미널에
돌려주어 평소처럼 텍스트를 선택하고 스크롤할 수 있고, 다시 누르면 flinktop이 받습니다. 한 번만
선택할 때는 `Shift`를 누른 채 드래그해도 되고, macOS 터미널과 iTerm2에서는 `Option`을 누릅니다.

시간은 `3m 04s ago`처럼 상대적으로 나옵니다. 자리가 있으면 Flink log와 같은 클러스터 시간대의 날짜와
시각도 함께 나옵니다. Flink가 현재 시차만 알려 주므로, 서머타임이 바뀌기 전의 시각은 한 시간 어긋납니다.
칸에 다 들어가지 않는 값은 `…`로 끝납니다. job 안에서는 각 표 아래 패널이 선택한 행을 자세히
보여 줍니다. vertex는 operator tree와 Web Dashboard의 vertex Detail 탭과 같은 항목을,
체크포인트는 실패 메시지와 경로를 줄바꿈해서, exception은 stack trace와 함께 실패한 task들을
보여 줍니다.

vertex 패널에는 `[`와 `]`로 전환하는 탭이 더 있습니다. vertex의 subtask 목록, 재시작 전의
이전 시도, subtask를 TaskManager별로 묶은 목록, subtask별 back pressure와 watermark, user accumulator, 그리고 각
subtask가 거친 상태의 timeline입니다. 마지막 두 탭은 다음과 같습니다.

- **Metrics:** 자주 보는 지표와, 탭을 연 뒤의 값 변화를 차트와 그 범위로 보여 줍니다. `m`을 누르면 job
  코드에서 직접 등록한 커스텀 메트릭, 한 번 더 누르면 vertex의 모든 지표가 나옵니다. `/`를 누르면 전체
  지표가, 이미 filter가 있으면 그 결과가 나오고, 입력하는 동안 바로 좁혀집니다. `kafka lag`처럼 띄어 쓰면 두 단어가 모두 든 이름만
  남습니다. Enter는 filter를 유지합니다. 입력 중의 Esc는 입력 전으로 되돌리고, 그 뒤의 Esc가 자주 보는
  지표로 돌아갑니다. 고른 지표가 바뀌면
  차트는 처음부터 다시 쌓입니다.
- **FlameGraph:** task thread가 어디에 시간을 쓰는지 텍스트로 보여 주고, 직접 작성한 코드는 굵게
  표시합니다. `m`으로 전체, on-CPU, off-CPU를 전환합니다. 클러스터에 `rest.flamegraph.enabled: true`가
  필요하며, Flink는 누군가 볼 때만 thread를 표본 추출합니다.

![실행 중인 job의 vertex와, 선택한 vertex의 subtask별 back pressure](docs/img/job-running.png)

![Metrics 탭에서 m을 누른 모습: job이 직접 등록한 메트릭 네 개와 그 변화](docs/img/metrics.png)

체크포인트에서 `Enter`를 누르면 상세 화면이 열립니다. 어느 operator가 응답했는지, 각각 얼마나
걸리고 얼마나 저장했는지 보여 주고, 선택한 operator는 subtask마다 시작 지연, 정렬, sync, async 시간을
보여 줍니다. 체크포인트 목록에서 `[`와 `]`를 누르면 job의 체크포인트 설정으로 바뀌며, 값마다 그 값을
정하는 옵션 이름이 붙습니다.

![실패한 체크포인트: 끝내 응답하지 않은 operator가 빨갛게 표시된 모습](docs/img/checkpoint.png)

`5`로 여는 Job 절은 job의 실행 설정과 사용자 파라미터를 보여 주고, `[`와 `]`로 user accumulator,
job graph, Data Skew로 전환합니다. Data Skew는 vertex마다 subtask가 레코드를 얼마나 고르지 않게 받는지
보여 줍니다. `db.password`처럼 이름이 비밀 값으로 보이는 파라미터는 Flink가 값을 가려서 보냅니다. job은 이
페이지들 중 세 번째인 graph에서 열리므로 `5`를 눌러도 그대로입니다. 설정을 보려면 `[`를 두 번
누르세요.

job을 열면 graph부터 나오고, job 안 어디서든 `g`를 누르면 graph로 돌아옵니다. vertex마다 카드를 하나씩 그리고, 카드에는 상태,
병렬도, BUSY, BP를 적습니다. 카드는 데이터 흐름의 단계마다 한 열씩 놓입니다. 카드 사이의 선에는
`HASH`, `FWD`, `REBAL`처럼 레코드를 나누는 방식이 붙습니다. 각 방식의 뜻은
[가이드](GUIDE.ko.md#graph의-선에-붙은-이름)에 있습니다. 여러 vertex에서 온 선이 카드 앞에서
합쳐지는데 방식이 서로 다르면 `#1 BCAST, #3 HASH`처럼 vertex 번호와 함께 적습니다. 단계를 건너뛰는
선은 그 단계의 카드 사이로 지나갑니다. 병목의 원인인 vertex는 카드 테두리가
빨강이나 노랑이고, 그 병목을 기다리는 vertex는 노랑이며, 실행 중이 아닌 vertex는 상태 색으로
표시됩니다. 화살표나 `h` `j` `k` `l`로 카드를 옮기면 아래 패널이 선택한 vertex를 자세히 보여
주고, `Enter`는 그 vertex를 Vertices 절에서 모든 탭과 함께 엽니다. 화면보다 큰 graph는 선택한
카드를 따라 움직이고 단계를 통째로만 보여 줍니다. 화면 밖 단계로 이어지는 선은 `»`와 `«`로 표시합니다.
vertex에서 레코드가 나가는 동안에는 굵은 조각이 선을 따라 그 vertex를 읽는 쪽으로 움직입니다.
조각은 초록이고, 그 vertex의 back pressure나 선이 들어가는 vertex의 busy에 따라 vertex 표와 같은
기준으로 노랑이나 빨강이 됩니다. `f`로 멈출 수 있고, 느린
연결에서는 0.2초마다 몇 칸씩 다시 그리는 부담이 줄어듭니다. 터미널이 100열 이상이면 패널 옆의 Map이 graph 전체를 점으로 보여 줍니다.
테두리에 색이 없는 카드는 초록 점이고, 나머지는 테두리와 같은 색입니다. 지금 화면에 있는 단계와
행에는 네모를 칩니다. `m`은 vertex 목록과 그 왼쪽의 선으로
바꿔 보여 주며, 카드가 들어가지 않는 크기에서는 이 목록이 대신 나옵니다.

![job의 graph: source가 바쁜 vertex로, 그리고 그 vertex를 건너뛰어 두 sink 중 하나로 이어지는 모습](docs/img/graph.png)

Cluster 화면은 JobManager와 각 TaskManager를 나열하고, slot, CPU 부하, heap과 managed memory
사용량, 마지막 heartbeat를 보여 줍니다. TaskManager를 선택하면 패널에 주소, 하드웨어, 메모리
구성이 나옵니다. `Enter`를 누르면 노드의 log, stdout, log 파일, thread dump를 엽니다. 16 MB보다
큰 log는 마지막 16 MB만 보여 줍니다. container처럼 Flink가 console에 log를 쓰는 환경에서는
보여 줄 log 파일이 없으니 `docker logs`나 `kubectl logs`로 읽으세요.

![JobManager와 TaskManager 두 대가 있는 Cluster 화면](docs/img/cluster.png)

![노드 화면에서 실패를 검색한 JobManager의 log](docs/img/node-log.png)

노드 화면의 Metrics 탭은 heap, metaspace, managed, direct, network 메모리와 garbage collection, CPU,
thread, 열린 파일 수를 보여 주고 갱신 주기마다 다시 읽습니다. 주요 값은 sparkline으로도 나옵니다. JobManager에는 탭이 두 개 더 있습니다.
Config는 시작할 때 받은 설정이고, Env는 JVM 버전, 옵션, classpath와 업로드된 jar입니다. 모두 log처럼 `/`로 검색할 수
있습니다.

## 진단

진단은 flinktop이 읽은 수치에 정해진 규칙을 적용한 결과입니다. 수치가 같으면 답도 항상 같습니다.

![Diagnosis 절: 병목과 그 때문에 실패하는 체크포인트](docs/img/diagnosis.ko.png)

**Analysis 화면**은 모든 job과 노드의 문제를 심각한 순서로 보여 줍니다. 문제를 선택하면 job에 어떤
영향이 있는지, 무엇을 먼저 할지, 근거는 무엇인지, Flink에서는 뭐라고 부르는지 나옵니다. `Enter`를
누르면 할 일과 설정이 모두 있는 job의 Diagnosis 절이나 Cluster 화면의 그 노드로 가고, `Esc`로
돌아옵니다.

확인은 flinktop을 켜는 순간 시작합니다. 시작 화면은 첫 확인이 얼마나 됐는지 최대 3초 동안 보여 주며,
아무 키나 누르면 넘어갑니다. 그 뒤로는 화면 이름 옆에 문제 수가 나오고, 모두 확인할 때까지 `…`가
붙습니다. 병목은 20초, 늦은 heartbeat는 30초, 가득 찬 heap은 60초를 지켜봐야 하기 때문입니다. `?`는
찾은 문제는 없지만 읽지 못한 것이 있다는 뜻입니다. 켜기 전의 일은 Flink가 기억하는 실패, 실패한
체크포인트, 실패한 job까지만 알 수 있고, 이미 사라진 TaskManager는 알 수 없습니다.

Analysis 화면에서 `a`를 누르면 선택한 문제의 원인을 더 깊이 찾습니다. 시간이 걸리는 일이라 요청할
때만 하며, 더 살펴볼 것이 있을 때 상태 줄에 안내가 나옵니다.

| 문제 | flinktop이 읽는 것 |
|---|---|
| job이 실패하거나 TaskManager가 사라지거나 응답하지 않음 | 문제가 생기기 전 2분 동안의 JobManager와 그 TaskManager 로그. 응답이 없는 동안의 로그도 봅니다. |
| 체크포인트 실패 | JobManager 로그. Flink 화면에 나오지 않는 이유가 여기에 있습니다. |
| vertex가 데이터를 제때 처리하지 못함 | 가장 바쁜 subtask의 thread가 하는 일. 1~2초 동안 5번 봅니다. |

![원인을 찾은 결과: vertex가 job 코드의 어느 줄에서 기다리는지 표시](docs/img/investigation.png)

단계마다 진행 상황을 보여 주고, 크기를 알면 막대도 나옵니다. `Esc`를 누르면 멈추고 그때까지 찾은 것은
1분 동안 남기며, `a`를 다시 누르면 새로 찾습니다. Flink는 로그의 일부만 주지 않으므로 매번 로그 전체를 읽고,
16MB가 넘으면 끝부분에서만 찾습니다. 사라진 TaskManager의 로그나 콘솔에만 쓰는 로그는 Flink가 보여 줄
수 없고, 시각은 Flink 기본 로그 형식에서만 읽습니다. JobManager 로그에는 모든 job이 섞여 있으므로 그
job이나 TaskManager를 언급한 줄만 유력한 원인으로 봅니다. TaskManager가 사라진 시각은 flinktop을 실행한 장비의 시계를
따릅니다.

**job 화면**에서는 job 이름 아래 줄에 가장 심각한 문제가 나옵니다. Vertices 절은 병목에 `●`를 붙이고,
`4`로 여는 Diagnosis 절은 찾은 문제를 모두 보여 줍니다. 병목, back pressure, 체크포인트, 최근 1시간의
실패를 진단하고, 실패한 job은 그 원인을 설명합니다. 병목은 20초 동안 이어진 뒤에 알립니다.

**Cluster 화면**에서는 1분 동안 가득 찬 heap, 가득 찬 metaspace, 멈춘 heartbeat, flinktop을 켜 둔 동안
사라진 TaskManager를 알려 줍니다.

**현재 값**은 추천하는 설정 옆 대괄호에 나옵니다.

| 표시 | 의미 |
|---|---|
| `현재 …` | job이나 TaskManager에 적용 중이라고 Flink가 알려 준 값입니다. TaskManager마다 다르면 범위로 나옵니다. |
| `클러스터 설정 …` | JobManager가 시작할 때 받은 값입니다. job이나 TaskManager 자체 설정이 덮어쓸 수 있습니다. |
| `클러스터 설정에 없음` | 거기서 정하지 않았습니다. job도 정하지 않았다면 Flink 기본값이 적용됩니다. |
| `현재 값을 읽지 못함` | Flink가 응답하지 않았습니다. |

**Jobs 화면**의 DIAG 열은 모든 job의 진단을 요약하고, 표 위의 줄은 선택한 job을 설명합니다.

| DIAG | 의미 |
|---|---|
| `●2` | 문제 2건. 심각한 문제가 있으면 빨강, 아니면 노랑입니다. |
| `○` | 문제일 수 있어 확인하는 중입니다. |
| `ok` | 찾은 문제가 없습니다. |
| `?` | 판단하지 못한 부분이 있습니다. Flink가 source의 BUSY를 주지 않는 경우 등입니다. |
| `…` | 아직 확인하지 않았습니다. |
| `-` | 완료됐거나 취소된 job입니다. |

flinktop은 Jobs, Cluster, Analysis 화면이 열려 있는 동안에만 job마다 최대 10초에 한 번 확인하고, 처음
3초를 빼면 여기에 전체 시간의 약 1/4까지만 씁니다. 한 번 확인할 때 vertex마다 요청 1건과 추가 요청
4건을 보냅니다. 노드는 모든 화면에서 같은 주기로 읽으며, TaskManager마다 요청 1건과 추가 요청 2건을
보냅니다. 연결이 느리고
job이 많으면 여러 번 갱신하는 동안 열이 차례로 채워집니다.

## 바꾸지 않는 것

flinktop은 [Semantic Versioning](https://semver.org/lang/ko/)을 따릅니다. 1.0.0부터 아래 항목을 없애거나
바꾸는 것은 메이저 릴리즈에서만 합니다.

- **옵션:** 이름, 기본값, 뜻
- **키:** [키](#키)에 적힌 각 키의 동작
- **클러스터에 하는 일:** `--allow-actions`가 없으면 읽기만 하고, 있어도 확인받지 않은 요청은 보내지
  않습니다.
- **종료 코드:** 종료하면 `0`이고, Flink에 연결하지 못했어도 같습니다. 시작하지 못했거나 오류로 끝나면
  `1`, 옵션이 잘못되면 `2`입니다. 그 밖의 값은 비정상 종료나 signal을 뜻합니다.
- **Flink 버전:** 1.20부터 지원한 모든 버전. 새 Flink 버전은 마이너 릴리즈에서 추가합니다.

옵션과 키는 마이너 릴리즈에서 추가할 수 있습니다. 화면의 문구와 배치, 종료할 때 출력하는 내용, 진단의
기준과 조언은 어느 릴리즈에서나 바뀔 수 있으니 스크립트로 읽지 마세요. 1.0.0 전에는 마이너 릴리즈에서
이 항목도 바뀔 수 있으며, 바뀌면 [변경 이력](CHANGELOG.md)에 적습니다.

## 기여

버그 제보, 제안, pull request를 환영합니다. 빌드와 테스트 방법, 로컬 Flink 클러스터에서 변경을
확인하는 방법은 [CONTRIBUTING.md](CONTRIBUTING.md)에 있습니다. 보안 문제는
[SECURITY.md](SECURITY.md)의 안내에 따라 알려 주세요. 릴리즈별 변경 사항은
[변경 이력](CHANGELOG.md)에, 앞으로의 계획은 [로드맵](ROADMAP.md)에 있습니다. 이 문서들은 영어로
씁니다.

## 라이선스

[Apache License, Version 2.0](LICENSE)으로 배포합니다.

---

Apache Flink, Flink, Apache는 The Apache Software Foundation의 상표입니다.
이 프로젝트는 The Apache Software Foundation과 제휴하거나 그 승인을 받지 않았습니다.
