# 運用しやすさと、ドライバに依らない契約の案

この文書は案である。5.11 の順序 1 だけを実装し、残りは実装していない。選択肢のあった事項は確認を受けて決めてあり、決定と理由は 7 章に書く。考え方は 4 章に書くが、残す先は API の境界とテストで、その対応を 5.1 に書く。対象のコミットと、参照した資料の版は 10 章の表に書く。

この文書で使う言葉は次のとおり。

| 言葉 | 意味 |
| --- | --- |
| 利用者 | gobworker を import するサービスの開発者。今は hakomichi だけ |
| 運用担当者 | 利用者のサービスを本番で動かし、障害に対処する人 |
| 項目 | ストアに置く、ジョブ 1 件の状態のレコード |
| 受信の持ち主 | キューからメッセージを受け取る側。`Loop.Run` ではキューのドライバ、`HandleEvent` では呼び出し側 |
| 退避先 | 配送を諦めたメッセージが行く場所。SQS では dead-letter queue |
| 信号 | アラームや調査に使えるテレメトリ。メトリクスの値、span の属性、ログの行 |

## 1. 背景と課題

課題は 3 つある。

1 つ目は、gobworker を組み込んだサービスで障害が起きたときに、運用担当者が状況を調べて対処する手段が足りないことである。運用担当者とは、そのサービスを本番で動かし、アラームを受けて、失敗したジョブを調べ、やり直すか止めるかを決める人を指す。開発者が兼ねる場合も含む。今の利用者は hakomichi だけなので、hakomichi の運用担当者がこれにあたる。

運用担当者が使える手段は、ライブラリが出すテレメトリ（メトリクス、span、ログ）と、ライブラリの関数（`Rerun`、`Cancel`、`Get`）の 2 種類である。今は次の 3 つがなく、[design.md](design.md) はどれもスコープ外にしている。

- 失敗したジョブを一覧する関数。今は、パーティションとジョブ ID を知っている項目を 1 件ずつ `Get` で読むしかない
- 処理時間と失敗数のメトリクス。今あるメトリクスは、破棄と再配送を数えるカウンタ 2 つだけである
- どのメトリクスにアラームを設定するかの指針

運用担当者が障害のときに知りたいことは 8 項目に整理した（5.10）。

2 つ目は、失敗の扱いが SQS の dead-letter queue（以下 DLQ）を前提にしていることである。ループは、直せないメッセージに何もせず（`keep`）、待てば直る失敗では可視性を延ばす（`retry`）。どちらも、キューが受信回数の上限でメッセージを諦めることを当てにしている（[loop.go:501](../internal/worker/loop.go#L501)）。ところがこの上限は契約のどこにもない。

- `Queue` の契約と `QueueLimits` に、受信回数の上限がない（[queue.go:20](../internal/worker/queue.go#L20)）
- `memqueue` は上限を持たず、消されないメッセージを受信させ続ける（[memqueue.go:121](../internal/memqueue/memqueue.go#L121)）
- `Queue` は公開の型で、利用者が実装できる。[package-minimal.md](package-minimal.md) の 3 章は hakomichi のキューのラッパを挙げている。ただし今の hakomichi に、`Requeue` を実装する型は見つからなかった
- `Registry.HandleEvent` の経路は、同じ本文をループと違う扱いにする（4.2）

このままでは、キューを別のものに替える、受信を呼び出し側が持つ、といった選択のたびに、失敗したメッセージがどこに残り、どのテレメトリで気づけるかを考え直すことになる。Redis 互換の Valkey に替える場合もドライバだけで対応できる形を目指す。

3 つ目は、検討の前提として渡された状況と、確認した事実に差があったことである。

- DLQ に入るのは `keep` だけではない。`retry` も受信回数を使う。event は項目を持たないので、subscriber が失敗し続けた event は DLQ にしか残らない（[loop.go:626](../internal/worker/loop.go#L626)）
- 「同時に 2 つ走らないことを保証する」は、コードの約束と違う。README は、リースを過ぎると両方が走ると書いている（[README.md](../README.md) の Support scope）。保証しているのは、古い attempt の書き込みが `ErrConflict` で落ちることである
- otelriver は semconv の名前に切り替えない。独自の名前に加えて出す（4.7）
- semconv には版がある。`messaging.system.name` は v1.45.0 で入った名前で、約 3 か月前に出た v1.44.0 までは `messaging.system`、値も `aws_sqs` だった。go.mod の otel v1.47.0 に同梱の semconv パッケージは v1.43.0 までである
- `OTEL_SEMCONV_STABILITY_OPT_IN` は、v1.24.0 以前の messaging 規約を出していた計装が移行するための変数で、gobworker は該当しない
- AGENTS.md はログのキーをテストで固定していると書くが、固定しているのは 3 つのメッセージの一部のキーだけである（[loop_test.go:215](../internal/worker/loop_test.go#L215)、[run_test.go:265](../internal/worker/run_test.go#L265)、[run_test.go:312](../internal/worker/run_test.go#L312)）
- [design.md](design.md) の Assumptions and constraints にあった SDK の版（v1.48.0、v1.73.2、v1.52.11）が go.mod とずれていた。順序 1 で go.mod の版に直した

## 2. 目的とスコープ

目的は次のとおり。

- 運用担当者が知りたいこと（5.10 の 8 項目）のそれぞれを、メトリクスのアラーム 1 つか、関数の呼び出し 1 回で調べられるようにする
- 失敗がどこに残るか、どの信号で気づけるか、再配送が何回で終わるかを、特定のドライバの仕組みではなく、ドライバの契約とライブラリのテレメトリで説明できるようにする
- `internal/worker` を変えずに、Valkey のキューとストアのドライバを書ける契約にする
- 原則のうち守れていない箇所を直すか、原則の文を事実に合わせる

やらないことは次のとおり。

- Valkey のドライバを書くこと。この案は契約を揃えるところまでで、ドライバは別の案にする
- 管理画面と、一覧ややり直しの関数だけを集めた新しい型
- 動いているジョブの一覧。索引の書き込みが 1 ジョブあたり 2 回増える（6 章）
- タイムアウトを過ぎたハンドラを止めること、強制停止、順序の保証。design.md のスコープ外のままにする
- 退避先（DLQ など）の中身を読む API
- 送り手のトレースを引き継ぐこと

design.md の Out of scope は「DynamoDB 以外のストアと、SQS 以外のキュー」を挙げている。3 つ目の目的はこれを一部覆す。理由は、Valkey に替える場合もドライバで対応できる形を目指す、という方針を受けたことである。覆すのは契約までで、ドライバを書くことはスコープ外のままにする。実装のときに、design.md のこの行と、AGENTS.md のドライバの一覧の書き方を直す。

## 3. 前提と制約

- AGENTS.md の規則に従う。`pkg/` は別名と 1 文の転送だけ、`internal/worker` は AWS を import しない、キューの上限は `Queue.Limits` でドライバから受け取る、利用者が読む名前はテストでリテラルで固定する
- 利用者は hakomichi だけである。hakomichi と hakomichi-terraform を検索して、次を確かめた
  - `HandleEvent` は、Lambda の SQS のイベントソースから自前のラッパを通して呼んでいる。失敗したメッセージだけを再配送させ、失敗は自前のカウンタで数える
  - サービスのキューは redrive policy を持ち、`maxReceiveCount` は 20 である。保持期間は元のキューが 7 日、DLQ が 14 日である
  - ECS のワーカーのロールに `sqs:GetQueueAttributes` はない
  - package-minimal.md が書く `Store` と DynamoDB の `API` のフェイクは、今回は確かめていない
- OpenTelemetry の messaging の規約は v1.45.0 の時点ですべて Development で、名前が変わりうる
- DynamoDB と SQS のドライバは LocalStack でしか動かしていない（design.md の Risks and open questions）
- Valkey は文書を読んだだけで、動かしてはいない

## 4. 全体構成

### 4.1 失敗が残る場所

失敗が残る場所は 3 つで、規則は 1 つにできる。項目に書ける失敗は項目に残し、項目がないか書けない失敗は、受信の持ち主の退避先に残す。退避先とは、配送を諦めたメッセージが行く場所で、持ち主はキューのドライバか、`HandleEvent` の呼び出し側である。SQS の DLQ はその 1 つの実現にすぎない。

```mermaid
flowchart LR
  subgraph routes["受信の経路"]
    R1["Loop.Run と Loop.Once"]
    R2["Registry.HandleEvent"]
  end
  C{"失敗の分類"}
  R1 --> C
  R2 --> C
  C -->|"項目に書ける失敗"| I[("項目: failed と理由")]
  C -->|"項目がないか書けない失敗"| D[("受信の持ち主の退避先")]
  C -->|"不正な内容"| T["ログとカウンタだけ"]
  D -.- D1["sqsqueue: redrive policy の DLQ"]
  D -.- D2["memqueue: なし。戻り続ける"]
  D -.- D3["HandleEvent: 呼び出し側の再配送"]
```

今のコードでの対応は次のとおり。

| 失敗 | 扱い | 残る場所 |
| --- | --- | --- |
| ハンドラのエラー | failures を数え、backoff で積み直す | 上限で項目が failed |
| `Permanent` | その場で failed | 項目 |
| panic | エラーと同じ | 項目 |
| ワーカーの強制終了 | リース切れの引き継ぎで 1 回数える | 項目 |
| 停止の合図 | Release。数えない | なし |
| ストアやキューの呼び出しの失敗 | `retry` | 退避先 |
| subscriber のエラー | `retry` | 退避先 |
| 読めない本文、ハンドラなし、終端にせず nil を返したハンドラ | `keep` | 退避先 |
| 不正な内容（`ErrInvalid`） | 削除 | ログとカウンタ |

既定の再試行は 5 回で、backoff は 1 分、2 分、4 分、8 分（README の Options）。失敗し続けるジョブは約 15 分で failed になる。早く failed にして人が `Rerun` する設計なので、失敗の一覧は付加機能ではなく失敗の扱いの一部である。backoff は 10% の幅で散らしている（[loop.go:906](../internal/worker/loop.go#L906)）。`retry` の可視性の倍増は散らしていなかった（[loop.go:524](../internal/worker/loop.go#L524)）。順序 1 で、これにも同じ幅の散らしを足した（5.4）。

### 4.2 利用経路

ライブラリの入口は受信、送信、ストアだけの 3 種類ある。受信の経路が 2 つあり、失敗の扱いと信号が揃っていない。

| 経路 | 入口 | 受信の持ち主 | 失敗が残る場所 | ライブラリが出す信号 |
| --- | --- | --- | --- | --- |
| ワーカー | `Loop.Run`、`Loop.Once` | キューのドライバ | 項目、ドライバの退避先 | span、カウンタ 2 つ、ログ |
| 呼び出し側が受信 | `Registry.HandleEvent` | 呼び出し側（AWS Lambda など） | 呼び出し側の再配送と退避先 | なし。戻り値のエラーだけ |
| 送信 | `Loop.Trigger`、`Loop.Rerun`、`Deps.Dispatch` | なし | 戻り値のエラー | なし |
| ストアだけ | `Table.Cancel`、`Get` | なし | 戻り値のエラー | なし |

`HandleEvent` は event だけを扱う。同じ本文でも、ループとは次の点が違う（[registry.go:186](../internal/worker/registry.go#L186)）。

| 分類 | ループ | `HandleEvent` |
| --- | --- | --- |
| 不正な内容 | 削除し、`discarded` を加算し、エラーのログを出す | nil を返す。ログもカウンタもない |
| 読めない本文 | `keep` | `ErrUnreadable` を包んだエラー |
| subscriber なし | `keep` | エラー。区別する値がない |
| 後で呼び直す（`requeueAfter`） | `requeue` | エラー。失敗と区別する値がない |
| subscriber のエラー | `retry` | エラー |

hakomichi はこの経路を Lambda で使っている。失敗を入口ごとに数えるために、`HandleEvent` がエラーを返した本文を自分でもう一度 `Decode` して種別を得ている。不正な内容は nil が返るので、数えられない。

送信とストアだけの経路は、呼び出し側が戻り値を見る。スケジューラのプロセスなら終了コードが信号になるので、この案では変えない。

### 4.3 受信の流れ

ループが受信した 1 件は、4 つの結末か破棄のどれかで終わる。図は今のコードの流れで、1 枚目が本文の解読と event、2 枚目がジョブである（[loop.go:552](../internal/worker/loop.go#L552) から [loop.go:878](../internal/worker/loop.go#L878)）。

```mermaid
flowchart LR
  RCV["受信"] --> DEC{"Decode"}
  DEC -->|"ErrInvalid"| DISC["破棄: 削除して discarded を加算"]
  DEC -->|"他のエラー"| KEEP["keep: 何もしない"]
  DEC -->|"drop"| ACK["ack: 削除"]
  DEC -->|"job"| JOB["ジョブの流れ（次の図）"]
  DEC -->|"event"| SUB{"subscriber"}
  SUB -->|"なし、または ErrUnreadable"| KEEP
  SUB -->|"nil"| ACK
  SUB -->|"requeueAfter が正"| REQ["requeue: 送り直して削除"]
  SUB -->|"エラー"| RETRY["retry: 可視性を延ばす"]
  RETRY -->|"受信回数が尽きる"| DL[("退避先")]
  KEEP -->|"受信回数が尽きる"| DL
```

ジョブは、項目を取れるかどうかと、ハンドラの戻りで分かれる。

```mermaid
flowchart LR
  JOB["job"] --> KIND{"kind のハンドラ"}
  KIND -->|"なし"| KEEP["keep: 何もしない"]
  KIND -->|"あり"| TAKE{"項目を取る"}
  TAKE -->|"ストアのエラー"| RETRY["retry: 可視性を延ばす"]
  TAKE -->|"終端、または期限切れの canceling"| ACK["ack: 削除"]
  TAKE -->|"他のワーカーのリース内"| REQ["requeue: 送り直して削除"]
  TAKE -->|"引き継ぎで失敗数が上限"| FAILED["項目を failed にして ack"]
  TAKE -->|"取れた"| RUN{"ハンドラの戻り"}
  RUN -->|"nil で項目が終端"| ACK
  RUN -->|"nil で項目が非終端"| KEEP
  RUN -->|"ErrReleased"| REQ
  RUN -->|"エラーで上限未満"| REQ
  RUN -->|"Permanent、または上限"| FAILED
  RUN -->|"結果をストアに書けない"| RETRY
  RETRY -->|"受信回数が尽きる"| DL[("退避先")]
  KEEP -->|"受信回数が尽きる"| DL
```

`requeue` になる理由は 5 つある。subscriber が後で呼び直しを求めた、他のワーカーがリースを持っている、停止の合図で手放した、ハンドラのエラーで backoff を待つ、取り消し中にハンドラが失敗した。今はどれも span の `outcome` が `requeue` になるだけで、区別できない。

### 4.4 項目の状態

項目の遷移はストアの条件つき書き込みで決まる。図は dynamostore の条件式から起こした（[dynamostore.go:96](../internal/dynamostore/dynamostore.go#L96) から [dynamostore.go:484](../internal/dynamostore/dynamostore.go#L484)）。

```mermaid
stateDiagram-v2
  [*] --> running: Take
  [*] --> canceled: Cancel（項目がないとき）
  running --> running: Checkpoint、Release、Retake、Fail（上限未満）
  running --> canceling: Cancel
  running --> finalizing: Finalize
  finalizing --> finalizing: Fail（上限未満）
  finalizing --> running: Retake（リース切れ）
  finalizing --> succeeded: Finish
  running --> failed: Fail（上限か Permanent）、Retake（上限）
  finalizing --> failed: Fail（上限か Permanent）、Retake（上限）
  canceling --> canceling: Checkpoint、Release、Fail
  canceling --> canceled: MarkCanceled、CancelExpired
  succeeded --> [*]: expires_at
  failed --> [*]: expires_at
  canceled --> [*]: expires_at
  note right of running
    非終端の項目は expires_at を持たない。
    メッセージが退避先に移るか消えると、
    running のまま残る
  end note
```

`Cancel` は running の項目だけを canceling にし、finalizing と終端の項目は変えずに状態を返す。図の注記が 5.4 の 1 つ目の穴である。

### 4.5 保証の境界

ライブラリが守るのは項目の遷移で、ハンドラの副作用は守らない。配送は少なくとも 1 回、ジョブ ID による重複の排除は項目がある間、古い attempt の書き込みは落とす、の 3 つがライブラリ側にある。冪等、順序、時間での打ち切りは利用者側にある。

実行の重なりは防いでいない。リースを過ぎると次の図のとおり両方のハンドラが走り、守られるのは項目だけである。

```mermaid
sequenceDiagram
  participant A as ワーカー A
  participant S as ストア
  participant Q as キュー
  participant B as ワーカー B
  Q->>A: メッセージ
  A->>S: Take
  S-->>A: attempt 1 とリース
  Note over A: チェックポイントせずにリースを過ぎる
  Q->>B: 可視性が切れた同じメッセージ
  B->>S: Take
  S-->>B: ErrExists
  B->>S: Get
  S-->>B: running でリース切れ
  B->>S: Retake（attempt と failures が読んだ値のままなら）
  S-->>B: attempt 2、failures 1
  Note over A,B: ここから両方のハンドラが走る
  A->>S: Checkpoint（attempt 1）
  S-->>A: ErrConflict
```

この保証には前提が 2 つある。リースの比較は各ワーカーの時計に依る。そして、ストアが確認した書き込みを失わないことに依る。後者は今どこにも書かれていない。DynamoDB を使う間は問題にしてこなかったが、Valkey のレプリケーションでは成り立たない場合がある（5.2）。ライブラリの保証はストアの保証を超えない。

### 4.6 ジョブ、event、定期処理

概念は 2 つである。項目を持つ仕事がジョブで、定期処理は ID を時刻から導くジョブとして実装している（[registry.go:259](../internal/worker/registry.go#L259)）。項目を持たない通知が event である。入口が 3 つあるのはハンドラの約束が違うからで、ジョブは自分で項目を終わらせ、短い定期処理はライブラリが終わらせ、event は呼び直しの待ちを返す。

### 4.7 他のライブラリと論文の答え

版は 10 章の表に書く。

| 論点 | 出典 | 内容 | この案での採り方 |
| --- | --- | --- | --- |
| 冪等は誰が持つか | [Saltzer ら（1984）](https://web.mit.edu/Saltzer/www/publications/endtoend/endtoend.txt) | 重複の抑止は端のアプリにしか完全には作れず、下の層のものは性能の補助である | 冪等はハンドラに残す。ジョブ ID の重複排除は補助と位置づける |
| リースの前提 | [Gray と Cheriton（1989）](https://www.andrew.cmu.edu/course/15-440/assets/READINGS/gray1989.pdf) | "Leases depend on well-behaved clocks." | 時計への依存を保証の文に書く |
| やり直せる操作 | [Lampson（1983）](https://www.microsoft.com/en-us/research/wp-content/uploads/2016/02/acrobat-17.pdf) | 値の保存はやり直せるが、加算はやり直せない | `Progress` を累計にした判断と合う |
| 再試行と障害 | [Bronson ら（2021）](https://sigops.org/s/conferences/hotos/2021/papers/hotos21-s11-bronson.pdf) | 再試行は障害を持続させる仕組みになりやすい | 再試行に上限を持たせる。`retry` にも散らしを足す |
| 止め方と始め方 | [Candea と Fox（2003）](https://www.usenix.org/legacy/events/hotos03/tech/full_papers/candea/candea_html/index.html) | 止め方は 1 つ（クラッシュ）、始め方は 1 つ（回復）にする | 強制終了もリース切れの引き継ぎで回復する今の形と合う |
| 時間の上限 | [River](https://github.com/riverqueue/river/blob/v0.51.2/client.go)、[Temporal](https://github.com/temporalio/documentation/blob/main/docs/encyclopedia/detecting-activity-failures.mdx) | River は既定 1 分で context を切る。Temporal は Activity にタイムアウトの指定を必須にする | 切らずに超過を知らせる。gobworker の選択として原則に書く |
| 失敗したジョブの扱い | [Sidekiq の wiki](https://github.com/sidekiq/sidekiq/wiki/Error-Handling)、River、[asynq](https://github.com/hibiken/asynq/blob/v0.26.0/inspector.go) | Sidekiq は 25 回、約 20 日かけて再試行してから Dead set に置く。River は `JobList`、asynq は `Inspector` 型で一覧を出す | 一覧は出す。型は足さず、ストアのドライバの型に置く |
| 止まったジョブの回収 | [Oban](https://github.com/oban-bg/oban/blob/v2.24.0/lib/oban/lifeline.ex) | 実行中のまま 1 時間たったジョブを、時間だけを見て戻す | 止まった項目の回収は別の issue にする（7 章） |
| 規約の名前の出し方 | [otelriver](https://github.com/riverqueue/rivercontrib/blob/v0.12.0/otelriver/middleware.go) | 独自の名前に加えて、設定で semconv のメトリクスも出す | 同じ形にする（5.6） |
| 成功と失敗のメトリクス | [semconv の recording-errors](https://github.com/open-telemetry/semantic-conventions/blob/v1.45.0/docs/general/recording-errors.md) | 成功と失敗を 1 つのメトリクスにまとめ、`error.type` で分ける | 失敗数はヒストグラムの件数から引く（5.5） |
| DLQ のアラーム | [Builders' Library](https://aws.amazon.com/builders-library/avoiding-insurmountable-queue-backlogs/) | DLQ の信号は遅く、それだけには頼れない | ライブラリの信号を 1 層目にする（5.9） |
| アラームの考え方 | [Google SRE の本の 6 章](https://sre.google/sre-book/monitoring-distributed-systems/) | 原因より症状で鳴らし、呼び出しはどれも対処できるものにする | 不具合の信号は 1 件で、負荷の信号は割合で鳴らす |

## 5. 詳細設計

### 5.1 原則と、それを表す場所

原則は文書にせず、API の境界とテストで表す。表の右の列が、実装したときに原則が残る場所である。

| 原則 | 言い直し | 表す場所 |
| --- | --- | --- |
| 状態の正は項目 | ジョブの状態の正は項目である。event は項目を持たない | storetest。event の扱いは loop のテスト |
| 重複を防ぐ | 配送は少なくとも 1 回。項目への書き込みは attempt で締め出す。実行の重なりは、リース内にチェックポイントする限り起きない。どれも、ストアが確認した書き込みを失わない限りで成り立つ | storetest の条件つき書き込みのテスト、`Store` の契約のコメント、README の Support scope |
| 待ちには上限がある | ライブラリ自身の待ちには上限がある。利用者のコードの待ちは切らず、超過を知らせる | `CallTimeout` のテスト、`QueueLimits.MaxReceives` がゼロのときの開始時の警告、`overdue` のカウンタ |
| 設定の誤りは始める前に拒む | 変えない | `New` と `Run` の検査のテスト |
| 新しく足す | 失敗の行き先と上限はドライバの契約に書く。ループは特定のドライバの仕組みを当てにしない | `QueueLimits`、queuetest、storetest |
| 新しく足す | 受信の経路が違っても、分類は同じ。信号は受信の持ち主が出す | `HandleEvent` とループの分類を同じ表で固定するテスト。揃わない行は 7 章に残す |

機能を足す基準は次の 5 つにする。

1. 名前で使う利用者がいるか、運用担当者が知りたいこと（5.10）のどれかを調べられるようにする
2. ライブラリにしか作れない。登録するときにハンドラを包めば済むものは入れない
3. 原則を破らない
4. 増える契約を数えられ、テストで固定できる
5. 既存の型のメソッドかフィールドで足り、新しい公開の型を足さない

運用担当者が呼ぶ関数（一覧、やり直し、取り消し）の置き場所は、今の形を規則にする。ストアだけで済む操作はストアのドライバの型に置き（`Cancel`、5.7 の一覧）、送信が要る操作は `Loop` に置く（`Trigger`、`Rerun`）。これまでの 4 つの決定（ライフサイクルのインタフェースを足さない、Middleware を持たない、ライブラリにしか測れないものだけを出す、失敗の一覧は退避先ではなくストアに置く）は覆さない。

### 5.2 ドライバの契約

`internal/worker` が当てにしているものを、契約に書かれているかどうかで並べる。Valkey の列は文書を読んだ当てはめで、設計も実装もしていない。

| 当てにしているもの | 今の契約 | sqsqueue と dynamostore | Valkey での当てはめ | 契約の不足 |
| --- | --- | --- | --- | --- |
| 遅延つきの送信 | `Send` と `MaxDelay` | 遅延は 15 分まで | ソート済みセットのスコアを見える時刻にする | なし |
| 可視性の変更 | `ChangeVisibility` と `MaxVisibility` | 12 時間まで | スコアの書き換え。ストリームなら `XCLAIM` の `IDLE` | なし |
| 受信回数 | `Received.ReceiveCount` は 1 から | SQS が数える | ストリームの配送カウンタか、ドライバが数える | なし |
| 受信の上限と退避先 | 定めがない | redrive policy の DLQ | ドライバが別のキーに移す | ある（5.3） |
| 待ちつきの受信 | `Receive` と `MaxReceiveWait` | 20 秒まで | ブロックするコマンドかポーリング | なし |
| 送り直し | `Requeue` は送ってから消す | Send のあと Delete | スクリプト 1 回で済む | なし |
| 条件つきの書き込み | `Store` の各メソッドと storetest | 条件式 | スクリプトは原子的に実行される | なし |
| 書いた直後に読める | コメントだけ（[dynamostore.go:145](../internal/dynamostore/dynamostore.go#L145)） | 強整合の読み | プライマリから読む | `Store` の契約に書く |
| 確認した書き込みを失わない | 定めがない | 前提にしている。文書では確かめていない | 非同期レプリケーションで、失うことがある | `Store` の契約に書き、ドライバが強さを文書に書く |
| 終端の項目の期限 | `Options.Retention` | `expires_at` と TTL。削除は数日遅れうる | キーの期限。誤差は 0 から 1 ミリ秒 | なし |
| 利用者が読むデータの名前 | AGENTS.md は DynamoDB の属性名を挙げる | テストで固定 | ドライバごとにキーとフィールドの名前を固定 | AGENTS.md の文をドライバごとに直す |

Valkey の文書で確かめたことは次のとおり（[valkey-doc](https://github.com/valkey-io/valkey-doc)）。

- ストリームは配送の回数を数える。処理できないメッセージは、回数が決めた値に達したら消費側が別のストリームに移す、と文書が書いている（[streams-intro](https://github.com/valkey-io/valkey-doc/blob/main/topics/streams-intro.md)）。キューの側で自動的に退避する仕組みは書かれていない
- スクリプトは原子的に実行される（[eval-intro](https://github.com/valkey-io/valkey-doc/blob/main/topics/eval-intro.md)）
- レプリケーションは非同期で、Valkey Cluster は確認した書き込みを失うことがある。`WAIT` を使っても強整合にはならない（[cluster-tutorial](https://github.com/valkey-io/valkey-doc/blob/main/topics/cluster-tutorial.md)、[wait](https://github.com/valkey-io/valkey-doc/blob/main/commands/wait.md)）
- AOF を毎秒の fsync で使うと、障害のときに 1 秒ぶんの書き込みを失うことがある（[persistence](https://github.com/valkey-io/valkey-doc/blob/main/topics/persistence.md)）
- ストリームの文書に、遅延つきの配送の記述は見つからなかった。無いと確かめたわけではない

インタフェースを読んで見つけた不足は 3 つである。受信の上限（5.3）、ストアの耐久と読みの整合を契約に書くこと、利用者が読むデータの名前をドライバごとの契約にすることである。Valkey のストアでは、フェイルオーバーで attempt が巻き戻ると、古い attempt の締め出しが効かない場面がありうる。これは契約の形では防げないので、ドライバの文書に保証の強さとして書く。

ジョブ ID に `#` を使えない規則は DynamoDB のキーの形から来ているが、`internal/worker` にある（`ValidateKey`）。ID がどのドライバでも同じに使えるので、そのままにする。

### 5.3 受信の上限を契約に入れる

`QueueLimits` に、キューがメッセージを諦めるまでの受信回数を足す。AGENTS.md の「キューの上限はドライバから `Queue.Limits` で受け取る」を、抜けていた 1 つに当てはめるだけである。

```go
// QueueLimits are a queue driver's bounds. Zero means no bound.
type QueueLimits struct {
	MaxDelay       time.Duration
	MaxVisibility  time.Duration
	MaxReceiveWait time.Duration
	// MaxReceives bounds how often a message is received before the queue gives it up.
	MaxReceives int
}
```

フィールドなので、`Limits` を転送するラッパはそのまま通る。hakomichi に `Queue` を実装する型は見つからなかったので、変更はドライバの中に収まる見込みである。

| ドライバ | `MaxReceives` の出どころ | 諦めたメッセージ |
| --- | --- | --- |
| sqsqueue | `Resolve` が redrive policy の `maxReceiveCount` を読む。`sqs:GetQueueAttributes` が要る | SQS が DLQ に移す |
| memqueue | `Options.Limits.MaxReceives`。既定は実装時に決める | 受信させず、`Messages` のスナップショットに印を付ける |
| Valkey（将来） | ドライバの設定 | ドライバが別のキーに移す |

ループは 2 か所でこの値を使う。

- `Run` と `Once` は、`MaxReceives` がゼロのキューを開いたとき、警告のログを 1 行出して動かす。上限のないキューでは `keep` が終わらないことを知らせるためである。README は redrive policy を要件としているが、今は誰も確かめていない
- 受信回数が `MaxReceives` に達した受信が `retry` か `keep` で終わったとき、span とメトリクスに `<prefix>.worker.last_receive` を付ける。どのドライバでも同じ「これから退避先に移る」の信号になる

破壊的変更は 1 つで、IAM に `sqs:GetQueueAttributes` が要る。権限がないと `Resolve` が失敗し、キューを開けないので `Run` が始まらない。hakomichi では、ECS のワーカーのロールにこの権限を足す必要がある。redrive policy のないキューと、`MaxReceives` を返さない自作の `Queue` は、警告が出るだけで動く。

`maxReceiveCount` は、AWS の文書では「移される前に受信できる回数」である。ちょうど何回目の受信が最後になるかは、文書だけでは決めきれないので、実装のときに実機で測る。

### 5.4 守れていない待ちと設定

上限のない待ちは次のとおり。

| 箇所 | 事実 | 案 |
| --- | --- | --- |
| 非終端の項目 | `expires_at` は終端の書き込みだけが付ける。メッセージが退避先に移るか消えると、項目は running のまま残る | `last_receive` と `keep` の信号で気づけるようにする。一覧と送り直しは別の issue にする |
| `requeueAfter` | 回数の上限がない。送り直しは新しいメッセージなので受信回数も戻る（[sqsqueue.go:144](../internal/sqsqueue/sqsqueue.go#L144)） | 変えない。subscriber の選択として README に書く |
| `Protector` の呼び出し | `CallTimeout` を掛けずに、共有の mutex の中で呼んでいた（[loop.go:943](../internal/worker/loop.go#L943)、[loop.go:977](../internal/worker/loop.go#L977)）。ecsprotect は自前で 10 秒の上限を持つが、契約にはない | ループが `CallTimeout` を掛ける。実装済み |
| `keep` | 上限はキューの設定しだいで、検査していない | 5.3 |
| 停止後の `Run`、subscriber の context、`Timeout` を過ぎたハンドラ | 文書に書いてある例外 | 変えない。原則の言い直しに含める |

始める前に拒んでいない設定は次のとおり。

| 箇所 | 事実 | 案 |
| --- | --- | --- |
| `Heartbeat` と `Lease` | `Heartbeat` は負の値しか見ていなかった（[options.go:113](../internal/worker/options.go#L113)）。可視性はリースから決めて heartbeat でだけ延ばすので、`Lease` 以上だと、ジョブがリースを持っている間にメッセージが戻る。これはコードを読んだ推測で、その状況を動かして再現してはいない | `New` と `dynamostore.New` が、`Options.Heartbeat` が `Options.Lease` 以上のときに拒む。実装済み。`Spec.Lease` と短い定期処理のリースは比べない。短い定期処理はチェックポイントを書かず、heartbeat より短いリースを正しく使えるからである |
| キューの前提 | redrive policy を検査しない | 5.3 |
| ストアのテーブル | キューは開始時に開いて確かめるが、ストアは確かめない | 見送る（7 章） |
| `Options` を 2 か所に渡す | ループとストアで食い違っても検出できない（package-minimal.md の 7 章） | この案では扱わない |

待ちの上限とは別に、`retry` の可視性に散らしを足す（実装済み）。backoff と同じく、計算した値に 0.9 から 1.1 の係数を `Deps.Rand` で掛け、`RedeliveryMax` を超えないようにする。同時に失敗したメッセージが揃って戻るのを避けるためである。

### 5.5 メトリクス

常に出す独自の名前で、契約に加わる。[observe_test.go](../internal/worker/observe_test.go) にリテラルで足す。

| 名前 | 種類 | 属性 |
| --- | --- | --- |
| `<prefix>.worker.handle.duration` | ヒストグラム（秒）。受信 1 件ごと | service、queue、event_type、job.kind、outcome、error、requeue_reason、last_receive、job.status |
| `<prefix>.job.duration` | ヒストグラム（秒）。終わったジョブごと | service、job.kind、job.status |
| `<prefix>.worker.lease_expired` | カウンタ。失敗を数えた引き継ぎごと | service、job.kind |
| `<prefix>.worker.overdue` | カウンタ。取得 1 回につき 1 度 | service、job.kind |

新しい属性は 3 つで、値は閉じた一覧にする。span にも同じものを付ける。

| 属性 | 値 |
| --- | --- |
| `<prefix>.worker.error` | `handler`、`permanent`、`panic`、`not_terminal`、`store`、`subscriber`、`unreadable`、`no_handler`、`invalid` |
| `<prefix>.worker.requeue_reason` | `later`、`lease_held`、`released`、`backoff`、`canceling` |
| `<prefix>.worker.last_receive` | `true` のときだけ付ける |

失敗数は専用のカウンタにせず、ヒストグラムの件数から引く。カウンタ 2 つを別に持つのは、止まったジョブはハンドラが戻らず、ヒストグラムに記録されないからである。今の `overdue` の span は期限を過ぎた後の heartbeat ごとに出るので（[loop.go:808](../internal/worker/loop.go#L808)）、カウンタは取得 1 回につき 1 度だけ数える。ジョブ ID とテナントは付けない。動いているジョブの数は、ハンドラを包めば測れるので入れない。時間は `Deps.Now` で測り、テストで値を固定する。バケットの境界は秒から `Timeout` の既定の 6 時間までを覆うように実装時に決め、テストで固定する。

`<prefix>.job.duration` を記録する場所は、ジョブが終わる経路ごとに次のとおり。

| 終わり方 | コード | 今 span に job.status が付くか | 案 |
| --- | --- | --- | --- |
| ハンドラが nil を返し、項目が終端 | [loop.go:843](../internal/worker/loop.go#L843) | 付く。attempt を比べていない | attempt が同じときだけ記録する |
| heartbeat が同じ attempt の終端を見る | [loop.go:784](../internal/worker/loop.go#L784) | 付く | 記録する |
| `Fail` が終端を返す | [loop.go:869](../internal/worker/loop.go#L869) | 付く | 記録する |
| 引き継ぎで失敗数が上限 | [loop.go:714](../internal/worker/loop.go#L714) | 付く | 記録する |
| 期限切れの canceling を終える | [loop.go:689](../internal/worker/loop.go#L689) | 付かない | 記録し、span にも付ける。span の契約に 1 つ加わる |
| 取られる前の `Cancel` | [dynamostore.go:448](../internal/dynamostore/dynamostore.go#L448) | ループを通らない | 記録しない。走っていない |

1 行目には今も穴がある。引き継がれた古いハンドラが nil を返すと、新しい attempt が終わらせたジョブの `job.status` が古いほうの span にも付く。heartbeat の経路は attempt を比べているので、同じ比較を足す。span の値が変わるので、契約の修正として扱う。

### 5.6 semconv の opt-in

`Options.Semconv bool` を足す。立てると受信 1 件の span が次のように変わり、立てなければ何も変わらない。

- span の名前が `worker.handle` から `process <キューの設定名>` になる

- 属性 `messaging.system.name`、`messaging.operation.name`（`process`）、`messaging.operation.type`（`process`）、`messaging.destination.name`、`messaging.message.id`
- 失敗したときの `error.type` と、span の status
- メトリクス `messaging.process.duration` と `messaging.client.consumed.messages`

span の名前は 1 つしか持てないので、立てると `worker.handle` という名前でのフィルタは効かなくなる。README にそう書く。独自の属性（`<prefix>.worker.outcome` など）は立てても残るので、名前に依らないフィルタはそちらで書ける。`worker.job.lease_expired` と `worker.job.overdue` の span の名前は変えない。

semconv の Go パッケージは使わず、v1.45.0 の名前をリテラルで書いてテストで固定する。同梱のパッケージは v1.43.0 までで、旧名しか持たない。`OTEL_SEMCONV_STABILITY_OPT_IN` は読まない。

`messaging.system.name` の値はドライバが返す。規約は、一覧にない系には独自の値を使ってよいとしており、一覧に Redis と Valkey はない。sqsqueue は `aws.sqs` を返し、ほかのドライバは自分の値を返す。受け渡しは `QueueLimits.System` にする。上限ではない値を `QueueLimits` に置くことになるが、`Limits` を転送するラッパをそのまま通る。

`messaging.process.duration` の推奨の境界は 10 秒までなので、分から時間のジョブは最後のバケットに入る。この名前は規約どおりに出すだけで、長いジョブの分布は 5.5 のヒストグラムで見る。

### 5.7 失敗したジョブの一覧

`Cancel` と同じく、ストアのドライバの型に置く。`Store` のインタフェースには足さないので、自作のストアとフェイクは変えなくてよい。`pkg/` も変わらない。

```go
func (t *Table[M]) Failed(ctx context.Context, service string, since time.Time) iter.Seq2[worker.Item[M], error]
```

契約は storetest に書き、dynamostore と memstore の両方で通す。

- `service` が取ったジョブのうち、`since` 以降に failed で終わったものを新しい順に返す
- 返す項目は、読んだ時点で failed である
- 終わった直後の項目が出るまでの遅れは、ドライバが文書に書く

dynamostore の実現は次の図のとおりで、失敗した項目だけが載る疎な索引を使う。

```mermaid
flowchart LR
  W["failed にする 3 つの書き込み"] -->|"同じ更新で failed_in に service を写す"| T[("テーブル")]
  T -.->|"非同期に反映"| G[("GSI: failed_in と finished_at、キーだけを射影")]
  F["Table.Failed"] -->|"Query"| G
  F -->|"当たったキーを強整合の GetItem で読み直す"| T
  F --> O["Item を順に返す"]
```

- failed にする書き込みは 3 つある（[dynamostore.go:186](../internal/dynamostore/dynamostore.go#L186)、[dynamostore.go:291](../internal/dynamostore/dynamostore.go#L291)、[dynamostore.go:316](../internal/dynamostore/dynamostore.go#L316)）
- 索引は利用者が作る。名前は規約で固定する。テーブルの定義は今も利用者が持っている
- GSI は結果整合なので、当たった項目を読み直して failed のものだけを返す
- コストは、failed 1 件につき索引の書き込み 1 回と、一覧 1 件につき読み 1 回

破壊的変更は 2 つある。`dynamostore.API` に `Query` が加わり、hakomichi のフェイクに 1 メソッドが要る。`failed_in` が予約の属性名になり、同じ名前の meta は拒まれる。IAM には `dynamodb:Query` が加わる。

制約は 3 つある。この変更より前に failed になった項目は載らない。`Rerun` 済みの項目も一覧に残る。TTL の削除は遅れるので、期限を過ぎた項目が出ることがある。

Valkey では、ソート済みセットを同じスクリプトで更新すれば同じ契約を満たせる見込みである。設計はしていない。

### 5.8 HandleEvent の経路

`HandleEvent` は service も prefix もプロバイダも持たないので、span とメトリクスは足さない。受信を持つ呼び出し側が測る。揃えるのは分類である。

- 不正な内容を nil で返すのをやめ、`ErrInvalid` を包んだエラーを返す。呼び出し側が数えてから捨てられる。破壊的変更で、hakomichi の Lambda には `ErrInvalid` を見て再配送を求めない分岐が 1 つ要る。分岐がないと、不正なメッセージが受信の上限まで再配送される
- 4.2 の表を、ループと `HandleEvent` の両方に同じ本文を渡すテストで固定する

subscriber がないことには、メッセージが届く前に気づけるようにする。event のキーに subscriber があるかを返すメソッドを `Registry` に足す。ジョブの `Registry.Spec` と同じ読み戻しで、利用者が起動時かテストで、届くはずの種別をすべて確かめられる。名前は実装のときに決める。

```go
// Subscribed reports whether an event with key has a subscriber, exact or by prefix.
func (r *Registry[M]) Subscribed(key string) bool
```

subscriber がないことは、ライブラリだけではコンパイル時に検出できない。subscriber は文字列のキーで実行時に登録され（[registry.go:74](../internal/worker/registry.go#L74)）、届くキーは送り手が決めるからである。コンパイル時に検出できるのは、利用者が event の定義から「種別ごとに 1 メソッド」のインタフェースを生成する場合で、これはライブラリの外でできる。

`requeueAfter` は、この案のあともエラーの中で失敗と区別できない。区別するには公開の名前が要るので、求める利用者が出るまで足さない。

### 5.9 アラーム

README に節を足す。信号は 2 層に分ける。1 層目はライブラリが出すもので、どのドライバでも同じである。2 層目はドライバごとの指標で、README の各ドライバの節に書く。考え方は、不具合を示す信号は 1 件で鳴らし、負荷を示す信号は割合と時間幅で鳴らすことである。

1 層目は次のとおり。

| 信号 | 閾値の考え方 | 意味 |
| --- | --- | --- |
| `last_receive` の件数 | 0 を超えたら | メッセージが退避先に移る |
| `outcome` が `keep` の件数 | 0 を超えたら | コードを直すまで通らない。退避先より早く分かる |
| `<prefix>.worker.discarded` | 0 を超えたら | 送り手の不具合 |
| `job.status` が `failed` の件数 | 少量なら 1 件、多量なら割合 | 人が `Rerun` を判断する |
| `<prefix>.worker.overdue` | 0 を超えたら | 止まっているジョブ |
| `<prefix>.worker.lease_expired` | 時間幅あたりの件数 | ワーカーが落ちている |
| `outcome` が `retry` の割合 | 5 分から 15 分の割合 | ストアやキューの不調。呼び出しではなくチケットにする |
| `requeue_reason` が `released` の件数 | 見るだけ | デプロイとスケールインで手放した数 |

2 層目の sqsqueue は次のとおり。

| 信号 | 閾値の考え方 | 注意 |
| --- | --- | --- |
| DLQ の `ApproximateNumberOfMessagesVisible` | 0 を超えたら | 自動で移ったメッセージは `NumberOfMessagesSent` に数えられない |
| 元のキューの `ApproximateAgeOfOldestMessage` | 許容する待ち時間 | 3 回以上受信されたメッセージは後ろに回り、送り直しでも年齢が戻るので、未処理の滞留しか測れない |

DLQ の保持期間は元のキューより長くする。標準キューでは、期限が最初に送った時刻から数えられるからである。この注意と、退避先に何が入るか（4.1 の表）を sqsqueue の節に書く。`HandleEvent` の経路では、呼び出し側の基盤の指標を使う。

### 5.10 運用担当者が知りたいこと

障害のときに運用担当者が知りたいことを 8 項目に整理し、今の調べ方と、この案での扱いを並べる。

| 知りたいこと | 今の調べ方 | 足りない点 | この案での扱い |
| --- | --- | --- | --- |
| 今どのジョブが動いているか | パーティションとジョブ ID を知っていれば `Get` で読む | 一覧する関数がない | スコープ外。索引の書き込みが 1 ジョブあたり 2 回増える |
| どのジョブが失敗したか | 項目の状態（failed）と理由、ログ | 一覧する関数も、件数のメトリクスもない | メトリクス（5.5）と一覧の関数（5.7）を足す |
| どのジョブが止まったままか | `overdue` と `lease_expired` の span | メッセージがなくなった項目を見つける方法がない | カウンタと `last_receive` を足す。一覧と送り直しは別の issue にする |
| 失敗したジョブをどうやり直すか | `Rerun`、`Trigger` の `--attempt` | 退避先に移ったメッセージの戻し方が書かれていない | README のドライバの節に書く |
| 動いているジョブをどう止めるか | `Cancel` | チェックポイントしないハンドラは止まらない | スコープ外 |
| デプロイやスケールインでジョブがどうなるか | README の Stopping。手放したジョブは別のワーカーが続ける | 手放した件数を数えられない。`requeue` の理由を区別できないため | `requeue_reason` を足す（5.5） |
| 退避先に何が入っているか | 受信ごとのログ | どの失敗が退避先に行くかと、保持期間が書かれていない | README に書く。中身を読む API はスコープ外 |
| 何にアラームを設定すればよいか | カウンタ 2 つ | 処理時間、失敗、`keep` の信号がない | README に指針を書く（5.9） |

### 5.11 実装の順序

1. `Heartbeat` と `Lease` の検査、`Protector` の呼び出しへの `CallTimeout`、`retry` の散らし、design.md の版の修正（5.4）
2. `QueueLimits.MaxReceives`、開始時の警告、`Store` の契約のコメント、キューの共通のテスト（5.3、5.2）
3. メトリクスと 3 つの属性（5.5）
4. semconv の opt-in（5.6）
5. 失敗の一覧（5.7）
6. `HandleEvent` の分類と、subscriber の読み戻しのメソッド（5.8）
7. README のアラームとドライバの節、AGENTS.md と design.md の文の修正（5.9）

2 を 3 より先にするのは、`last_receive` が `MaxReceives` を要るからである。

順序 1 は実装した。既存のテストはテスト用の乱数を 0.5 に固定しており、散らしの係数が 1.0 になるので、可視性の期待値は変わらなかった。`go vet`、`go test`、`go test -race -short` と、CI と同じ golangci-lint v2.15.0 が通ることを確かめた。

## 6. 検討した代替案と却下理由

| 案 | 却下の理由 |
| --- | --- |
| DLQ を前提のままにし、README だけ直す | `Queue` は公開されていてラッパがあり、memqueue は上限を持たない。上限をドライバから受け取る規則にも合わない |
| `Queue` に退避のメソッドを足す | すべてのラッパとフェイクに実装が要る。SQS は自分で移すので、sqsqueue では空の実装になる |
| ループが受信回数を数えて自分で削除する | 行き先のないメッセージを失う |
| 諦めたメッセージを渡すコールバックを `Deps` に足す | 求める利用者がいない。退避先を持たないキューを使う利用者が出たら見直す |
| 失敗をすべて退避先に置く、またはすべて項目に置く | 前者はジョブの失敗の理由と進捗を失う。後者は、ジョブ ID を読めないメッセージに項目を作れない |
| 一覧ややり直しの関数を集めた `Inspector` 型 | 新しい公開の型が要る。既存の型のメソッドで足りる |
| ライフサイクルのインタフェースと Middleware | 登録するときにハンドラを包めば済む。これまでの決定のとおり |
| semconv の名前に切り替える | Development の名前は 3 か月で変わった。契約にできない |
| `OTEL_SEMCONV_STABILITY_OPT_IN` を読む | v1.24.0 以前の規約を出していた計装のための変数である |
| 失敗の一覧を Scan で作る | テーブル全体を読む |
| 索引用の項目をトランザクションで書く | 書き込みが 2 倍になり、`API` に加わる操作も増える |
| 動いている項目も索引に載せる | 取得と終了で索引の書き込みが 2 回増える。求める利用者がいない |
| 失敗数の専用のカウンタ | ヒストグラムの件数と二重になる |
| `Timeout` で context を切る | design.md のスコープ外。途中で切られたハンドラの副作用を利用者が扱うことになる |

## 7. リスクと未決事項

### 決定した事項

選択肢のあった事項は、確認を受けて次のとおり決めた。推奨と違う選択が 3 つあり、その理由は聞いていないので、選択肢に書いた利点だけを記す。

| 事項 | 決定 | 理由 |
| --- | --- | --- |
| `MaxReceives` がゼロのキュー | 開始時に警告のログを出して動かす | 推奨は開始を拒むことだった。理由は聞いていない。利点は、上限のないキューをわざと使えること |
| sqsqueue の `MaxReceives` の出どころ | `Resolve` がキューの redrive policy から読む | 設定で受け取ると、実際のキューとずれても検出できない |
| キューの共通のテスト | `internal/queuetest` を足す | memqueue と sqsqueue が同じテストを通れば、ドライバの間のずれに気づける。将来のドライバも同じテストで契約を確かめられる |
| 失敗数のメトリクス | ヒストグラムの件数から引く | 同じ数を 2 か所に出さない。semconv の recording-errors も 1 つにまとめる形を勧める |
| `lease_expired` と `overdue` のカウンタ | 足す | 止まったジョブはヒストグラムに記録されない。`overdue` の span は heartbeat ごとに出るので、件数がジョブの数と合わない |
| `Options.Semconv` の形 | bool | 版を値にすると、ライブラリが複数の版の名前を持ち続けることになる |
| semconv の名前と AGENTS.md | 例外を 1 行書く。「`Options.Semconv` の名前は明記した版に従い、版の更新はリリースノートに書く」 | Development の名前は変わりうるので、版の更新を破壊的変更として扱わない |
| opt-in のときの span の名前 | `process <キューの設定名>` に変える | 推奨は `worker.handle` のままだった。理由は聞いていない。利点は、規約を前提にしたツールでそのまま表示されること |
| `messaging.system.name` の受け渡し | `QueueLimits.System` | `Limits` を転送するラッパを通る。任意のインタフェースはラッパで隠れる |
| 一覧に使う `Query` | `dynamostore.API` に足す | 渡し忘れがコンパイル時に分かる |
| `HandleEvent` の不正な内容 | `ErrInvalid` を包んだエラーを返す | 呼び出し側が数えてから捨てられる。今は跡を残さずに消える |
| subscriber がないことに気づく方法 | 読み戻しのメソッドを `Registry` に足す | コンパイル時には検出できない（5.8）。ジョブの `Registry.Spec` と同じ形で、起動時かテストで確かめられる |
| `HandleEvent` の `requeueAfter` の区別 | 見送る | 区別には公開の名前が要る。hakomichi の Lambda は失敗と同じく再配送に任せている |
| 止まった項目の一覧と送り直し | 別の issue にする | 動作中の項目の索引が要り、書き込みが増える。5.5 の信号を入れた後で、要るかを判断する |
| 開始時のストアの検査 | 見送る | 呼び出しと IAM が増え、`Store` の契約に検査の手段が要る。ストアの失敗は `retry` の割合で気づける |
| `retry` の散らし | backoff と同じ 10% の幅で足す | 推奨は見送ることだった。理由は聞いていない。利点は、ストアの障害から戻るときにメッセージが一斉に戻るのを和らげること |

### 残っている未決事項

どれも実装のときに決める。

| 事項 | 決めるための条件 |
| --- | --- |
| memqueue の `MaxReceives` の既定 | ゼロにすると、memqueue を使うテストで開始時の警告が出る。既存のテストのログの期待値への影響を見て決める |
| ヒストグラムのバケットの境界 | 秒から `Timeout` の既定の 6 時間までを覆う値を、hakomichi のジョブの長さを見て決める |
| 読み戻しのメソッドの名前 | `Subscribed` を案とする。`Registry.Spec` との並びを見て決める |
| 失敗の一覧に使う GSI の名前 | hakomichi-terraform の命名に合わせて決める |
| `maxReceiveCount` の何回目が最後の受信か | 実機の SQS で測る |

### リスクと、確かめていないこと

- この契約で Valkey のドライバが書けるかは、5.2 の当てはめまでしか確かめていない。確かめる方法はドライバを書くことである
- Valkey のストアでは、フェイルオーバーで確認済みの書き込みを失うと、古い attempt の締め出しとジョブ ID の重複排除が破れうる。契約の形では防げない
- sqsqueue が `sqs:GetQueueAttributes` を使うようになると、権限のないワーカーは始まらなくなる。hakomichi-terraform の ECS のワーカーのロールにはこの権限がない。gobworker の版を上げる前に足す必要がある
- `MaxReceives` がゼロのキューは警告だけで動くので、`keep` のメッセージが保持期間の終わりまで戻り続ける構成を止められない
- `Options.Semconv` を立てると span の名前が変わる。`worker.handle` でフィルタしているダッシュボードやアラームがあれば効かなくなる。hakomichi にあるかは確かめていない
- `Fail` の `failures` の加算（[dynamostore.go:260](../internal/dynamostore/dynamostore.go#L260)）が、SDK の自動の再試行で二重になりうるかは確かめていない
- DynamoDB と SQS のドライバは LocalStack でしか動かしていない。GSI の遅れは LocalStack では再現しない見込みで、これも確かめていない

## 8. 検証方法

テストは AGENTS.md の規則に従い、1 つの振る舞いに 1 つ、期待値はリテラルで書く。`time.Sleep` は使わず、`testing/synctest` か偽の時計を使う。

| 変更 | テスト | 完了の条件 |
| --- | --- | --- |
| `Heartbeat` と `Lease` | `TestNew_HeartbeatNotShorterThanLease_Rejected` | `New` がエラーを返す |
| `Protector` の上限 | `TestLoop_ProtectHangs_EndsAtCallTimeout`、`TestLoop_UnprotectHangs_EndsAtCallTimeout` | synctest の中で、`CallTimeout` で戻る |
| `retry` の散らし | `TestLoop_RetryWithLowestRand_VisibilityTenPercentShorter`、`TestLoop_RetryJitterAboveRedeliveryMax_Capped` | 固定した `Rand` で、可視性の値がリテラルで一致する。`RedeliveryMax` を超えない |
| 受信の上限 | `TestRun_QueueWithoutReceiveLimit_LogsWarning`、`TestQueue_ReceivedMaxReceivesTimes_NotReceivedAgain` | 警告のログが 1 行出て、`Run` は始まる。memqueue が上限で受信をやめる |
| キューの共通のテスト | memqueue と、`GOBWORKER_AWS_ENDPOINT` があるときの sqsqueue に同じテストを通す | 受信回数、送り直し、可視性、上限が同じに振る舞う |
| メトリクスと属性 | `TestLoop_ObservedNames_Fixed` に名前と値を足す。結末ごとに 1 つのテスト | 名前、属性、値がリテラルで一致する |
| `job.duration` | 5.5 の終わり方ごとに 1 つのテスト | 偽の時計で秒数が一致する |
| semconv | `TestLoop_SemconvOff_NoMessagingAttributes`、`TestLoop_SemconvOn_MessagingNamesFixed`、`TestLoop_SemconvOn_SpanNamedProcessQueue` | 立てないときに 1 つも出ず、span の名前は `worker.handle` のまま。立てたときに v1.45.0 の名前が出て、span の名前が `process jobs` になる |
| 失敗の一覧 | storetest に契約を足す。dynamostore は送るリクエストをリテラルで固定する | memstore と dynamostore が同じテストを通る。failed の書き込み 3 つが `failed_in` を含む |
| `HandleEvent` | 4.2 の表の行ごとに 1 つのテスト | 不正な内容と読めない本文が、ループと同じ分類になる。`requeueAfter` と subscriber なしは、今の戻り値のまま固定する |
| subscriber の読み戻し | `TestRegistry_KeyWithSubscriber_SubscribedTrue`、`TestRegistry_KeyWithoutSubscriber_SubscribedFalse` | 完全一致と prefix の両方で true、どちらもなければ false |

全体では、次の 4 つが通ることを確かめる。

```sh
go vet ./...
go test ./...
go test -race -short ./...
golangci-lint run
```

`go doc -short` で数える `pkg/` の行は増えない見込みである。足すのはフィールドと、ドライバの型のメソッドだけだからである。実装のときに数えて確かめる。

## 9. 確かめた範囲

| 深さ | 対象 |
| --- | --- |
| 全文を読んだ | `internal/worker` のテスト以外のファイルのうち config.go の後半を除くもの、dynamostore、sqsqueue、ecsprotect、observe_test.go、design.md、README.md、package-minimal.md |
| 該当する箇所を原文で読んだ | semconv の messaging-spans、messaging-metrics、sqs、recording-errors、error と属性の一覧。River の client.go。otelriver の middleware.go。asynq の inspector.go と wiki。Oban の lifeline.ex。Sidekiq の wiki の Error Handling。AWS の SQS と DynamoDB の開発者ガイド 7 ページ。memqueue と memstore の該当する関数 |
| 語句で検索して前後を読んだ | Saltzer ら、Gray と Cheriton、Candea と Fox、Bronson ら、Lampson。Builders' Library の 3 本。Google SRE の本の 6 章と Workbook の 1 章。Temporal の 1 ページ。Valkey の文書 11 ページ |
| 確かめられなかった | Helland の "Idempotence Is Not a Medical Condition"（2 つの URL が 403 を返した）。Sagas と Gray（1985）は取得していない |

補足は次のとおり。

- Builders' Library と Google SRE の本は、学術論文ではなく実務者の文書である
- PDF は使い捨てのコンテナの中で pdftotext を使って文字にして読んだ
- package-layout.md は 2 つの範囲だけ、config.go の後半は関数の一覧だけを読んだ
- Sidekiq の wiki のページの更新日は、取得した原文になく、確かめていない
- Temporal の文書と valkey-doc は版のタグがなく、main を読んだ
- hakomichi と hakomichi-terraform は、`HandleEvent`、`Queue` の実装、SQS の定義と IAM を検索して該当する箇所だけを読んだ。ほかの記述は package-minimal.md に依る
- 図は対象のコミットのコードから起こした。コードを動かして確かめたものではない
- 図の 6 枚は、mermaid-cli と手元の Chrome で描画して目で確かめた。GitHub での表示は確かめていない

## 10. 版

| 対象 | 版 | 補足 |
| --- | --- | --- |
| gobworker | main 4e283b9 | タグ v0.4.0。コードへのリンクの行番号は、順序 1 を実装した後のもの |
| Go | go1.27.3 | go.mod は go 1.26.0 |
| go.opentelemetry.io/otel | v1.47.0 | 同梱の semconv パッケージは v1.43.0 まで |
| aws-sdk-go-v2 | v1.49.0 | DynamoDB は v1.74.4、SQS は v1.53.3 |
| OpenTelemetry semantic conventions | v1.45.0 | 2026-11-02 公開。比較に読んだ v1.44.0 は 2026-08-04 公開 |
| River | v0.51.2 | 2026-11-09 公開 |
| rivercontrib（otelriver） | v0.12.0 | 2026-07-24 公開 |
| asynq | v0.26.0 | 2026-02-03 公開 |
| Oban | v2.24.0 | 2026-08-25 公開 |
| Sidekiq の wiki | 版なし | ページの更新日は確かめていない |
| Temporal の文書 | main | 版のタグがない |
| Valkey | 9.2.1 | 2026-11-26 公開。最新のリリース |
| valkey-doc | main 086d863 | 版のタグがない |
| hakomichi | d9aa8171a | gobworker v0.4.0 を使う |
| hakomichi-terraform | 551b213 | |
| LocalStack | 4.4.0 | design.md の記述による。今回は動かしていない |
| mermaid-cli | 12.2.0 | 図の描画の確認に使った |
| pdftotext | 25.12.0 | 論文の PDF を文字にするのに使った |
