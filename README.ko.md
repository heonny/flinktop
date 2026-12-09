# flinktop

[English](README.md)

Apache Flink 클러스터를 위한 터미널 UI 모니터입니다.

![Jobs 화면: 실행 중, 취소, 실패, 완료된 job](docs/img/jobs.png)

노트북에서 JobManager 웹 포트에 접근할 수 없는 현장 유지보수를 위해 만들었습니다. 클러스터
노드에 SSH로 접속해 그곳에서 `flinktop`을 실행하면 됩니다. Flink Web Dashboard가 쓰는 것과 같은
REST API를 읽고, 단일 바이너리로 배포되며, 읽기만 하므로 클러스터 상태를 바꾸지 않습니다.

Flink 2.0 이상을 지원합니다. 2.0.0, 2.2.1, 2.3.1에서 테스트했습니다.

job이 느리거나 실패하거나 메모리가 부족할 때 무엇을 보고 어떤 Flink 설정을 바꿀지는
[문제 진단 가이드](GUIDE.ko.md)에 정리했습니다.

## 사용법

```bash
flinktop                                  # http://localhost:8081, 2초마다 갱신
flinktop --url http://jobmanager:8081 --interval 5
```

| 키 | 동작 |
|---|---|
| `j` / `↓`, `k` / `↑` | 선택 이동 |
| `Enter` / `l` / `→` | 선택한 job, 노드, log 파일 열기 |
| `Tab` | Jobs와 Cluster 화면, job의 절, 노드의 탭 사이 전환 |
| `1`부터 `4` | 번호로 job의 절이나 노드의 탭으로 바로 이동 |
| `[` / `]` | vertex 표 아래 패널의 탭 전환 |
| `PageUp` / `PageDown` | vertex나 exception 표 아래 패널 스크롤, 또는 텍스트 한 페이지 이동 |
| `g` / `G` | log나 thread dump의 맨 위 또는 맨 끝으로 이동 |
| `/`, `n` / `N` | log나 thread dump 검색. ASCII 영문자는 대소문자를 구분하지 않으며, 다음이나 이전 결과로 이동 |
| `f` | log 따라가기. 갱신 주기마다 다시 읽고 끝에 머무름 |
| `Esc` / `h` / `←` | 한 단계 뒤로. job 목록에서는 종료 |
| `r` | 지금 갱신. 노드 화면에서는 열린 탭을 다시 읽음 |
| `q` | 종료 |

칸에 다 들어가지 않는 값은 `…`로 끝납니다. job 안에서는 각 표 아래 패널이 선택한 행을 자세히
보여 줍니다. vertex는 operator tree와 Web Dashboard의 vertex Detail 탭과 같은 항목을,
체크포인트는 실패 메시지와 경로를 줄바꿈해서, exception은 stack trace와 함께 실패한 task들을
보여 줍니다.

vertex 패널에는 `[`와 `]`로 전환하는 탭이 더 있습니다. vertex의 subtask 목록, 같은 subtask를
TaskManager별로 묶은 목록, subtask별 back pressure와 watermark, user accumulator, 그리고 각
subtask가 거친 상태의 timeline입니다.

![실행 중인 job의 vertex와 선택한 vertex의 패널](docs/img/job-running.png)

Cluster 화면은 JobManager와 각 TaskManager를 나열하고, slot, CPU 부하, heap과 managed memory
사용량, 마지막 heartbeat를 보여 줍니다. TaskManager를 선택하면 패널에 주소, 하드웨어, 메모리
구성이 나옵니다. `Enter`를 누르면 노드의 log, stdout, log 파일, thread dump를 엽니다. 16 MB보다
큰 log는 마지막 16 MB만 보여 줍니다. container처럼 Flink가 console에 log를 쓰는 환경에서는
보여 줄 log 파일이 없으니 `docker logs`나 `kubectl logs`로 읽으세요.

![JobManager와 TaskManager 두 대가 있는 Cluster 화면](docs/img/cluster.png)

![노드 화면에서 본 TaskManager의 log](docs/img/node-log.png)

## 이식 가능한 Linux 바이너리 빌드

```bash
rustup target add x86_64-unknown-linux-musl
cargo build --release --target x86_64-unknown-linux-musl
```

결과물은 런타임 의존성이 없어서 `scp`로 인터넷이 끊긴 서버에 복사해 쓸 수 있습니다.

## 라이선스

[Apache License, Version 2.0](LICENSE)으로 배포합니다.

---

Apache Flink, Flink, Apache는 The Apache Software Foundation의 상표입니다.
이 프로젝트는 The Apache Software Foundation과 제휴하거나 그 승인을 받지 않았습니다.
