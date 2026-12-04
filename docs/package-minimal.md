# pkg/ をさらに減らす案（改訂 3）

確認日 2026-12-05。対象は gobworker の restructure-packages ブランチ 90b5db7（docs/package-layout.md の構成を実装済み）。この案は 191d539 で実装した。結果は 9 章に書く。hakomichi の参照は origin/main ca640bf0e。Go は go1.27.3。

## 1. 背景と課題

docs/package-layout.md の構成で、`go doc -short` の行は 79 から 69 に減った。その後、ユーザから次の方針を受けた。

- pkg/ は最小限にする。API の形が変わってよく、破壊的変更も許容する
- hakomichi は gobworker v0.3 が固まってから合わせる。hakomichi の今の名前の使い方に合わせなくてよいが、機能は失わない
- 実行の設定値は Go の慣習に沿って渡す。context の値には入れない（改訂 2 では context に入れる案だったが、ユーザが Go の慣習に沿う形を選んだ）
- ドライバは最初の New に一度渡せば足りる。Trigger と Rerun は New が返す値のメソッドにする

改訂 1 は Fable（claude-fable-5-2）のレビューを受けた。この改訂 3 は、そのレビューの指摘と上の指示を取り込んでいる。

## 2. 目的とスコープ

目的は、利用者が名前で書く必要のある型と関数を減らすこと。

やらないこと:

- ループ、ストア、キューの振る舞いの変更。DynamoDB の属性名と時刻の文字列、テレメトリの名前と値、ログのキーは変えない
- 「公開した宣言のシグネチャに出る型は公開する」という規則の放棄。名前のない型が残ると、利用者はその型の値を宣言できない
- hakomichi の変更。v0.3 の後にユーザが行う

## 3. 前提と制約

hakomichi が失ってはいけない機能は次のとおり。根拠は hakomichi の origin/main のコードで、Fable のレビューでも確かめた。

- ジョブの登録、ハンドラ、進捗の記録、取り消し、止める合図
- Task.Message、Task.Claim.Attempt、Task.LastAttempt を読むこと（shipping の issue_shipping_labels.go:26）
- ハンドラを直接呼ぶ試験。フェイクの Recorder と止める合図のチャネルで、ステップの数を正確に決める（wms の plan_wave_test.go、allocate_wave_job_test.go など 6 ファイル）
- イベントの購読と、待ってから積み直す指示
- 短い定期の処理と長い定期の処理
- Trigger と Rerun。定期のタスクの処理は、DB と他のサービスを開く前に Trigger を呼ぶ（shared/server）
- ジョブ項目を読むこと（job.Items）と、試験でメモリのストアに項目を置くこと（memstore.Store.Put）
- ECS の外で保護の長さを検査すること（localProtector）
- キューのラッパを書くこと（awstest の ShortPoll と Watched）
- DynamoDB の API をフェイクに差し替える試験（item_wire_test.go）

internal/ の試験は振る舞いを保つ。ただし API の形が変わるところでは、名前の書き換えだけでは済まない。書き換えの要る試験は 5 章の最後に挙げる。

## 4. 全体構成

パッケージの構成（internal/worker、internal/<ドライバ>、pkg/gobworker、pkg/<ドライバ>）は変えない。変えるのは利用の流れで、次の形にする。

```go
opts := gobworker.Options{Prefix: "myapp"}
store, err := dynamostore.New[Job](dynamodb.NewFromConfig(cfg), "jobs", itemCodec{}, opts)
w, err := gobworker.New(gobworker.Deps[Job]{
	Service: "reports", Options: opts,
	Queues:  []gobworker.QueueConfig[Job]{{Name: "jobs", Registries: []*gobworker.Registry[Job]{reg}}},
	OpenQueue: func(ctx context.Context, name string) (gobworker.Queue, error) {
		return sqsqueue.Resolve(ctx, sqsClient, name)
	},
	Store: store, Codec: codec{}, RunCodec: runCodec{},
})
err = w.Run(ctx)                            // 受信のループ
err = w.Trigger(ctx, os.Args[1:])           // 定期のタスクの起動
err = w.Rerun(ctx, "TENANT#t-1", "job-1")  // failed のジョブの出し直し
```

決定: New は入出力をせず、依存と設定の形だけを検査する。キューを開くこと、ジョブの種別をキューと保護の上限に照らすこと、定期の処理に処理が登録されているかの検査は Run に移す。理由は、Trigger と Rerun が同じ値のメソッドになるため。キューを開くのを New に残すと、Trigger だけを動かすプロセスも全部のキューを開く。登録の検査を New に残すと、定期のタスクの処理は DB を開く前に、処理のない登録（周期だけ）で Trigger を呼べない。

決定: Trigger と Rerun は、ループの既定の Dispatcher（今の internal/worker の NewDispatcher）で送る。この Dispatcher は最初のジョブでキューを開くので、検査で拒んだコマンドはキューに触れない。Deps.Dispatch を渡したときは、そちらで送る。

## 5. 詳細設計

### 設定値

決定: Options は値のまま、`Deps.Options` と `dynamostore.New` の引数で渡す。context の値には入れない。理由は、context の値は要求ごとの値を運ぶもので、プロセスの設定を入れるのは Go の慣習から外れるため（context パッケージの doc に「Use context Values only for request-scoped data」とある）。Trigger と Rerun が Loop のメソッドになるので、Options を渡す先は New と dynamostore.New の 2 か所に減る。

決定: New は context を取らない。入出力をしないため。キューを開く Run、Trigger、Rerun が context を取る。

### 公開をやめるものと、代わりの形

| 公開をやめる | 代わりの形 |
| --- | --- |
| TriggerEnv、Trigger | `(*Loop[M]).Trigger(ctx, args []string) error`。周期は登録（NewRegistry に渡した Period）から読む |
| RerunEnv、Rerun | `(*Loop[M]).Rerun(ctx, partition, jobID string) error`。Rerunnable の判定は Deps.Queues の登録から引く |
| Config | `Deps.Queues []QueueConfig[M]` |
| Dispatcher | `Deps.Dispatch func(ctx context.Context, m M) error`。nil ならループの既定で送る |
| Handler | `Spec.Handler` を `func(ctx context.Context, t *Task[M]) error` にする |
| Subscriber、Result | `Subscribe` と `SubscribePrefix` は `func(ctx context.Context, value any) (requeueAfter time.Duration, err error)` を取る。0 以下は「済んだ」 |
| ScheduledFunc | `AddScheduledFunc(name string, lease time.Duration, fn func(ctx context.Context, at time.Time) error)`。lease の 0 は Options.Lease |
| ScheduledJobs | `AddScheduledJobs(name, kind string, units func(ctx context.Context, at time.Time) ([]Unit[M], error))` |
| IDs | ジョブ ID の導出を RunCodec の作る側に畳む。`Scheduled(unit M, service, kind, schedule string, at time.Time, key string) M`、`Trigger(service, kind, schedule string, at time.Time, attempt int, scheduledAt string) (M, error)`、`Rerun(m M, service string) M`。RunCodec は 4 メソッドのまま |
| Fields | `ItemCodec.Fields(m M) (meta map[string]string, payload []byte, err error)`、`Restore(ref Ref, meta map[string]string, payload []byte) (M, error)` |
| Getter | `Get` を Store に直接書く。TriggerEnv と RerunEnv がなくなるので、読むだけのストアを渡す口も残らない |
| Sender | `Send` を Queue に直接書く |
| Recorder | `Checkpoint`、`Finalize`、`Finish`、`MarkCanceled` を Store に直接書く |
| Parallel | `(*Task[M]).Parallel(ctx, limit, n, fn, done) error`。メソッドにして gobworker に残す |
| Clock | `Deps.Now func() time.Time`、`memqueue.Options.Now func() time.Time` |
| ProtectLimits | `Protector.Limits() (min, max time.Duration)` |
| pkg/ecsprotect の Protection | `FromEnv() (gobworker.Protector, bool)`。ECS の外では nil の interface を返す（型付きの nil にしない） |
| pkg/sqsqueue の API、Client | `New(c *sqs.Client, url string)`、`Resolve(ctx, c *sqs.Client, name string)`。internal はインタフェースのまま |

### 公開を続けるもの、足すもの

決定: NewTask は残し、`NewTask[M](it Item[M], s Store[M], stop <-chan struct{}, lease time.Duration, now func() time.Time) *Task[M]` にする。Recorder の代わりに Store を取る。理由は、ハンドラをループ越しに試験する方法が成り立たないため。Fable のレビューが実験で次を確かめた。

- ctx の取り消しで止める合図を出すと、ハンドラが止まるまでのステップの数が実行のたびに変わる
- `Loop.Once` はハンドラのエラーを返さない
- ハンドラの中の `t.Fatal` は `Once` を止める
- 2 回目の試行には時計を進める必要がある

hakomichi のフェイクは、memstore を埋め込んで書き込みを横取りすれば Store になる。

決定: ErrExists と ErrConflict を公開に戻す。理由は、Store の契約（Take は ErrExists、条件の外れた書き込みは ErrConflict）を名前で書けないと、Store のラッパやフェイクが正しく書けないため。2 つは var のまとまりに入るので、`go doc -short` の行は増えない。

残すもの:

| 残す | 理由 |
| --- | --- |
| Message、Ref | 利用者のメッセージ型が満たす契約 |
| Item、Status と定数 6 個、Progress、Claim | ジョブ項目を読む。Claim は Store のメソッドの引数で、Task.Claim.Attempt を hakomichi が読む |
| Store | Deps が取る。ラッパとフェイクを書く |
| Codec、Envelope、EnvelopeKind と定数 3 個 | キューの本文を読む契約。EnvelopeKind をやめると、ゼロ値の Envelope が「消す」を意味してしまう |
| RunCodec、ItemCodec | 利用者が実装する契約 |
| Queue、Received、QueueLimits | キューのラッパを書く。QueueLimits を 3 つの同じ型の戻り値にすると順を取り違えやすい |
| Protector | Deps が取る。localProtector を書く |
| Options、Period | 設定 |
| Registry、NewRegistry、Spec、Task、NewTask、Unit | 登録とハンドラ |
| Loop、New、Deps、QueueConfig | 入口 |
| Permanent、IsPermanent、ErrNotFound、ErrInvalid、ErrUnreadable、ErrReleased、ErrExists、ErrConflict | ハンドラ、codec、ストアが返し、比べる |
| pkg/dynamostore の API、Table、New | hakomichi の試験が DynamoDB の要求をフェイクで固定する |
| pkg/ecsprotect の MinProtect、MaxProtect、FromEnv | localProtector が ECS と同じ範囲を検査する |
| pkg/memqueue の Message、Options、Queue、New | 試験が消したメッセージと見える時刻を読む |
| pkg/memstore の Store、New | 試験で項目を置く |

### 数の見込み

`go doc -short` の行数。定数と変数のまとまりは 1 行に、型の下に字下げで出るコンストラクタも 1 行に数え、メソッドは数えない。

| パッケージ | v0.2.0 | 今（90b5db7） | この案 |
| --- | --- | --- | --- |
| gobworker | 59 | 52 | 33 |
| dynamostore | 3 | 3 | 3 |
| sqsqueue | 6 | 5 | 3 |
| ecsprotect | 4 | 3 | 2 |
| memqueue | 5 | 4 | 4 |
| memstore | 2 | 2 | 2 |
| 合計 | 79 | 69 | 47 |

gobworker の 33 は、今の 52 から 19 行を引いた見込み。

- 引く 19 行: TriggerEnv、Trigger、RerunEnv、Rerun、Config、Dispatcher、Handler、Subscriber、Result、ScheduledFunc、ScheduledJobs、IDs、Fields、Getter、Sender、Recorder、Parallel、Clock、ProtectLimits

### internal/ の試験で書き換えるもの

- Trigger と Rerun の試験（schedule_test.go、dispatch_test.go）は、Loop のメソッドの呼び出しに変える。`TestRerun_InvalidConfig_Rejected` が固定しているエラー文 `gobworker: queue reports configured twice` は、New が返すようになる。
- New の試験のうち、キューを開くことと上限の検査の試験（config_test.go、loop_test.go、run_test.go）は、New の後に Run か Once を呼ぶ形に変える。期待するエラー文は変えない。
- `TestParallel_*`（task_test.go）は `Task.Parallel` の試験にする。#18 の試験は残る。
- task_test.go の 4 メソッドの Recorder のフェイクは、memstore を埋め込む Store のフェイクにする。
- ItemCodec、RunCodec、Subscriber の形の変更に合わせて、codec_test.go と fixture_test.go を書き換える。

## 6. 検討した代替案と却下理由

- NewTask を消し、ハンドラの試験をループ越しにする（改訂 1 の案）。却下。止める合図のタイミングが決まらない、ハンドラのエラーが返らない、などの理由（5 章）。
- Parallel を hakomichi に移す（改訂 1 の案）。却下。移した Parallel の止める合図の試験に NewTask が要り、#18 の修正が gobworker の Task の約束事から離れる。メソッドにすれば同じ 1 行が減る。
- IDs の 3 メソッドを RunCodec に足す（改訂 1 の案）。却下。RunCodec が 7 メソッドになり、名前の衝突を避けるために `*ID` を付けることになる。導出を作る側に畳めば 4 メソッドのまま済む。
- Options を context の値で渡す（改訂 2 の案）。却下。context の値は要求ごとの値に使うという Go の慣習から外れる。
- 関数オプション（`New(deps, WithLease(...), ...)`）。却下。設定の数だけ公開の関数が増える。
- Store を中身の見えない構造体にする。却下。Claim は Task.Claim で残り、internal 用の部品が増える。
- 名前のない型を許す。却下。利用者がその型の値を宣言できない。

## 7. リスクと未決事項

- Options は New と dynamostore.New の 2 か所に渡す。違う値を渡すと、ストアの時刻の場所とループの時刻の場所がずれる。今と同じく doc comment で同じ値を渡すよう書く。
- New が入出力をしなくなるので、キューが見つからないことは Run の開始時に分かる。デプロイで落ちる場所が New から Run に移る。
- 定期のタスクの処理は、処理のない登録（周期だけ）で New を呼ぶ。ジョブの種別やハンドラのない Registry でも New が通ることを、試験で固定する必要がある。Rerun を呼ぶ処理は、ハンドラを含む登録が要る。hakomichi の rerun は今もそうしている。
- 関数型に置き換えた Handler、Subscriber、定期の処理、Dispatch は、pkg/ の `go doc` に名前も説明も出なくなる。説明は internal/worker の Spec、Registry、Deps のフィールドとメソッドの doc comment が持つ。
- pkg/ の外から `&gobworker.Task[M]{}` を作れる。そのような Task の Checkpoint は nil のストアで panic する。NewTask を使うよう doc comment に書く。
- `requeueAfter` は 0 以下を「済んだ」とする。負の値を誤りにするかは未決。
- 新しいタグ（v0.3.0）は push の前に決める。

## 8. 検証方法

1. gobworker で次が通る。
   - `go vet ./...`
   - `go test ./...`
   - `go test -race -short ./...`
   - `go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.15.0 run`
2. 書き換えた試験は、5 章の最後に挙げたもの以外で期待値を変えない。
3. `go list -deps ./internal/worker ./pkg/gobworker | grep aws-sdk` が何も出さない。pkg/sqsqueue は AWS のモジュールを import してよい。
4. pkg/ の `go doc -short` の行数と、識別子とメソッドの数を、変更前と同じ方法で数える。
5. 新しく試験で固定するもの:
   - 周期だけの登録で New と Trigger が通ること
   - Trigger と Rerun がキューを開くのは、検査を通った後だけであること

## 9. 実装の結果

191d539 で実装し、doc comment を直した最終のコミットで 8 章の 1 と 3 が通ることを確かめた（golangci-lint は 0 issues）。

案から変えた点:

- New の後の検査を試験する方法。5 章では New の後に Run か Once を呼ぶとしたが、Once は空のキューで受信を待つ。そのため internal/worker の export_test.go に、Run と Once が最初に呼ぶ検査だけを走らせる `Start` を足し、試験はそれを使う。検査が Run に移った試験は、名前を `TestNew_*` から `TestRun_*` に変えた（17 件）。
- `TestRerun_InvalidConfig_Rejected` は `TestNew_QueueConfiguredTwice_Rejected` にし、同じエラー文を New が返すことを固定する。`TestRerun_NoConfig_Rejected` は消した。Rerun は Loop のメソッドになり、設定のない Rerun は書けないため。
- Trigger と Rerun の RunCodec がないときのエラー文は、今のまま `gobworker: missing trigger dependencies` と `gobworker: missing rerun dependencies` にした。
- 周期だけの登録で New と Trigger が通ることは、schedule_test.go の `newTrigger`（ハンドラのない登録で Loop を作る）を使う Trigger の試験がすべて固定する。キューを開くのが検査の後であることは、`TestTrigger_Refused_OpensNoQueue` と `TestRerun_NotFailed_OpensNoQueue` が固定する。

数（8 章の 4）。行は `go doc -short` の行数、識別子とメソッドは、試験以外のファイルの公開のトップレベルの宣言と、公開の型の公開のメソッドを go/ast で数えたもの。

| パッケージ | v0.2.0 の行 | 90b5db7 の行 | 191d539 の行 |
| --- | --- | --- | --- |
| gobworker | 59 | 52 | 33 |
| dynamostore | 3 | 3 | 3 |
| sqsqueue | 6 | 5 | 3 |
| ecsprotect | 4 | 3 | 2 |
| memqueue | 5 | 4 | 4 |
| memstore | 2 | 2 | 2 |
| 合計 | 79 | 69 | 47 |

識別子は v0.2.0 の 111 から、pkg/ の 60 になった。pkg/ の別名からたどれるメソッドは、v0.2.0 の 66 から 56 になった。56 の内訳は internal/worker の Loop、Task、Registry の 19、dynamostore の 11、sqsqueue の 7、memqueue の 7、memstore の 12。ecsprotect の Protection は別名をやめたので、そのメソッド 3 は Protector のインタフェースを通してだけ呼べる。


### レビューを受けた修正

Fable による実装のレビュー（2026-12-05）の指摘のうち、次の 4 つを直した。

1. New の後に足した登録と、呼び出し側による Deps.Queues の書き換えが、New の検査をすり抜けていた。New は Deps.Queues とその Registries を複製する。Run は経路を計算し直し、New のものと違えば `gobworker: job kinds or schedules were registered after New` で拒む。単位の種別の検査も Run でやり直す。
2. 遅延して開いたキューが失敗すると、Run が先に記録したキューまで消えていた。Run も既定の dispatcher と同じ経路でキューを開くようにし、記録する処理（seed）をなくした。
3. Trigger の後の Run と、失敗した後の Run が、開いたキューをまた開いていた。2 と同じ経路で、開いたキューを持ち続ける。
4. 同じキューで、ジョブの種別と定期タスクの起動用の種別が重なっても、New が通っていた。New の経路の計算で拒む。エラー文は Run が返していたものと同じにした。

Go の規則のレビューの指摘のうち、非公開にしたメソッドの doc comment が旧名で始まる点と、internal/worker の package comment が `Package gobworker` で始まる点も直した。そのほかの判断の分かれる指摘（ErrFinished の公開、エラー文の接頭辞の二重、NewDispatcher の公開、別名の doc の補い）は直していない。
