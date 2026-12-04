# パッケージ構成の変更（internal/ と pkg/ への分割）

確認日 2026-12-05。gobworker は origin/main 241d5d9（タグ v0.2.0）、hakomichi は origin/main ca640bf0e、Go は go1.27.3（go.mod は go 1.26.0）。

この文書は最初の案で、90b5db7 で実装した。公開する名前はその後 [package-minimal.md](package-minimal.md) の改訂 3（191d539）でさらに減らした。internal/ と pkg/ の分け方と依存の規則はこの文書のまま、公開する名前の一覧は package-minimal.md が新しい。

## 1. 背景と課題

gobworker はモジュールのルートのパッケージに、ループの実装と利用者向けの型を同居させている。利用者は hakomichi だけだが、`go doc -short` が出すルートの公開の行は 59、ドライバを合わせて 79 ある（internal/storetest を除く）。hakomichi が使わない Default* 定数、DefaultBackoff、ValidateKey、ValidateLocation も公開しており、利用者が依存できる面が必要以上に広い。

前提として渡された状況と、確認した事実に差がある。

- タグは v0.1.0 だけではなく、v0.2.0 が 241d5d9（origin/main と同じ）に付いている。
- hakomichi の origin/main は 59c758347 ではなく ca640bf0e に進んでいる。ただし 59c758347..ca640bf0e に `.go` と go.mod の変更はない。
- hakomichi は gobworker v0.1.0 を使っており、#11〜#19 の変更にまだ追従していない。v0.1.0 にあって main にない名前（ScheduleDef、ScheduleSpec、Schedule、AddSchedule、AddJobSchedule、Deps.Queue、Deps.Registry、TriggerEnv.Schedules、TriggerEnv と RerunEnv の Codec と Queue）を使っている。したがって hakomichi 側の作業は import パスの付け替えだけでなく、v0.2.0 の API への移行を含む。

## 2. 目的とスコープ

目的は、pkg/ の下から公開する識別子を、hakomichi が v0.2.0 の API に移行した後に名前で使うものと、その公開型のシグネチャに現れる型だけに絞ること。実装は internal/ に置く。

やること:

- ルートのパッケージとドライバを internal/ に移し、pkg/ の下に公開用の薄いパッケージを置く
- hakomichi が使わない公開の識別子と公開型のメソッドを、公開から外す
- AGENTS.md の依存の規則、README.md、docs/design.md を新しい構成に合わせる
- hakomichi を v0.2.0 の API と新しい import パスに移す

やらないこと:

- ループやドライバの振る舞いの変更。DynamoDB の属性名と時刻の文字列、テレメトリの名前と値、ログのキーはテストがリテラル値で固定しており、変えない
- エラー文の接頭辞 `gobworker: ` と、計装名 `github.com/sasaron/gobworker`（loop.go の instrumentationName）の変更。import パスの一括置換で巻き込まない
- 後方互換。v0.1.0 と v0.2.0 の import パスは使えなくなる

## 3. 前提と制約

- internal/ の下は同じモジュールの中からしか import できない（Go の internal ディレクトリの規則）。hakomichi は別モジュールなので、hakomichi が使うものは pkg/ の下から公開する。
- 公開型を internal の型の別名にする。ジェネリック型の別名は Go 1.24 から言語仕様にある。go1.27.3 に同梱の言語仕様（Language version go1.27）の Alias declarations の節に「If the alias declaration specifies type parameters [Go 1.24], the type name denotes a generic alias」とあり、go.mod の go 1.26.0 で使える。手元の go1.27.3 で、ジェネリック型の別名と、それを返す転送関数を書いて `go vet` が通ることを確かめた。
- 別名は元の型と同一の型なので、元の型の公開のフィールドとメソッドは、別名を通してすべて使える。別名では隠せない。メソッドを隠すには internal 側で非公開にする。
- 同じ手元の確認で、`go doc` は別名の行とその型の説明だけを出し、元の型のフィールドとメソッドを出さないと分かった。公開型の詳しい説明は internal の側を読むことになる。
- ルートのパッケージは AWS のモジュールを import しない、という規則は、新しい構成では internal/worker と pkg/gobworker に対して守る。

## 4. 全体構成

```text
internal/worker        ループ、タスク、登録、設定、codec の契約、Trigger、Rerun、Parallel（今のルートをそのまま移す）
internal/dynamostore   ジョブ項目の DynamoDB のドライバ
internal/sqsqueue      SQS のドライバ
internal/ecsprotect    ECS Task Protection のドライバ
internal/memstore      メモリのジョブ項目（試験用）
internal/memqueue      メモリのキュー（試験用）
internal/storetest     ストアの共通の試験
pkg/gobworker          internal/worker の公開分の別名と転送
pkg/dynamostore        internal/dynamostore の公開分の別名と転送
pkg/sqsqueue           同上
pkg/ecsprotect         同上
pkg/memstore           同上
pkg/memqueue           同上
```

依存の向きは pkg → internal の一方向で、internal は pkg を import しない。

```text
pkg/gobworker ──▶ internal/worker ◀── internal/<ドライバ> ◀── pkg/<ドライバ>
                                    ◀── internal/storetest
pkg/<ドライバ> ──▶ pkg/gobworker（シグネチャに出る型の別名のため）
```

決定: ルートのコードは 1 つの internal/worker にまとめて移し、型の定義の層と実装の層には分けない。理由は、Options.floor、Config.routes、Registry の非公開のフィールドのように、今は同じパッケージの中で非公開のまま使っている部品が多く、パッケージを分けると公開せざるを得ず、別名を通して利用者から見えてしまうため。

決定: ドライバも internal/ に実体を置き、pkg/ には別名と転送だけを置く。理由は、sqsqueue の上限の定数、memqueue の既定の定数、ecsprotect.New のように、ドライバの試験が使うが hakomichi は使わない識別子を、試験を書き換えずに公開から外せるため。

## 5. 詳細設計

### pkg/ のパッケージの中身

pkg/ のファイルには、型の別名、定数と変数の再宣言、1 行で internal を呼ぶ転送関数だけを書く。ジェネリック関数は値として代入できないので、転送関数にする。

```go
package gobworker

import (
	"context"

	"github.com/sasaron/gobworker/internal/worker"
)

// Loop receives messages from the queues its Config names and handles them.
type Loop[M Message] = worker.Loop[M]

// New opens every configured queue and checks the job kinds of each.
func New[M Message](ctx context.Context, d Deps[M]) (*Loop[M], error) { return worker.New(ctx, d) }

const StatusRunning = worker.StatusRunning

var ErrNotFound = worker.ErrNotFound
```

### 公開の範囲を決める規則

1. hakomichi が v0.2.0 に移行した後に名前で使う識別子を公開する。
2. 1 で公開した型のフィールド、引数、戻り値に現れる型も公開する。名前の付かない型を残すと、利用者はその型の値を宣言できず、フェイクも書けない。
3. それ以外は公開しない。エラーの番兵は型ではないので 2 の対象にしない。

### pkg/gobworker が公開する識別子

型（41）:

- ジョブとその項目: Message、Ref、Item、Claim、Status、Progress、Spec、Handler、Task
- codec の契約: Codec、RunCodec、ItemCodec、Fields、IDs、Envelope、EnvelopeKind
- ドライバの契約: Queue、Sender、Received、QueueLimits、Store、Getter、Recorder、Protector、ProtectLimits、Clock
- 登録と設定: Registry、Subscriber、Result、Period、ScheduledFunc、ScheduledJobs、Unit、Options、Config、QueueConfig、Dispatcher
- ループと保守のコマンド: Loop、Deps、TriggerEnv、RerunEnv

関数（8）: New、NewRegistry、NewTask、Parallel、Trigger、Rerun、Permanent、IsPermanent

定数（9）: StatusRunning、StatusCanceling、StatusFinalizing、StatusSucceeded、StatusFailed、StatusCanceled、JobEnvelope、EventEnvelope、DropEnvelope

変数（4）: ErrNotFound、ErrInvalid、ErrUnreadable、ErrReleased

### pkg/gobworker で公開をやめる識別子

| 識別子 | 理由 |
| --- | --- |
| Default* の定数 14 個 | hakomichi は使わない。Options のゼロ値の説明は internal 側に残る |
| DefaultBackoff | 同上 |
| ValidateKey | ストアの規則。internal/worker に置き、internal/dynamostore と internal/memstore が使う |
| ValidateLocation | Options の検査の部品。hakomichi は使わない |
| IsTrigger | hakomichi が `args[0] == "schedule"` を自分で見る。rerun と republish の語を既に自分で見ており、そろう |
| NewDispatcher、QueueDispatcher | hakomichi はサービスごとにキューが 1 つなので、Codec で符号化して自分のキューに送る Dispatcher を hakomichi の job に持つ。Trigger の処理は Registry を持たず、NewDispatcher に渡す Config を組めないことも理由 |
| ErrExists | Store.Take の契約で、Store を実装しない hakomichi は使わない |
| ErrConflict | hakomichi は名前で使わない（job.ErrConflict の別名を宣言しているが、参照はない） |
| ErrFinished | hakomichi は worker.ErrFinished の別名を宣言しているが、参照はない |

### 公開型のメソッドで非公開にするもの

別名は元の型のメソッドを隠せないので、hakomichi が呼ばないメソッドを internal/worker で非公開にする。ドライバが使うものは internal/worker のパッケージ関数にする（pkg/gobworker からは転送しない）。

| メソッド | 移す先 |
| --- | --- |
| Config.Validate、Period.Validate、Spec.Validate、ScheduledFunc.Validate、ScheduledJobs.Validate | 非公開の validate。AddJob、AddScheduledFunc、New などが呼ぶ |
| Status.Terminal | 非公開 |
| Options.WithDefaults、Options.Validate | 非公開にし、dynamostore 用にパッケージ関数を internal/worker に置く |
| Item.Claim | 非公開にし、dynamostore と storetest 用にパッケージ関数を internal/worker に置く |

残す公開のメソッドは、Loop（Run、Once）、Registry（AddJob、AddScheduledFunc、AddScheduledJobs、Subscribe、SubscribePrefix、Spec、Validate、HandleEvent）、Task（Checkpoint、Finalize、Finish、MarkCanceled、Step、Stopping）と、ドライバの型のメソッド。ドライバのメソッドは Queue、Store、Recorder、Protector の契約を満たすためのものに加え、hakomichi が使う sqsqueue.Queue.URL、memqueue.Queue.Messages、memstore.Store.Put と、ジョブの取り消しの唯一の入口である Cancel（dynamostore.Table と memstore.Store）を残す。

### ドライバの公開の識別子

| パッケージ | 公開する | 公開をやめる |
| --- | --- | --- |
| pkg/dynamostore | API、Table、New | なし |
| pkg/sqsqueue | API、Client、Queue、New、Resolve | MaxDelay、MaxVisibility、MaxReceiveWait |
| pkg/ecsprotect | MinProtect、MaxProtect、Protection、FromEnv | New |
| pkg/memqueue | Message、Options、Queue、New | Default* の定数 4 個 |
| pkg/memstore | Store、New | なし |

sqsqueue の上限の定数は、hakomichi の試験がメモリのキューに SQS と同じ上限を渡すためと、上限を 1 秒超える待ちを作るためにだけ使っている。memqueue の既定の上限は SQS と同じ値なので、hakomichi は Limits を渡さず、上限が要る試験は `Queue.Limits()` で読む。ecsprotect の上限の定数は hakomichi の本番のコード（ECS の外で保護の長さを検査する localProtector）が使うので残す。

### 数の見込み

`go doc -short` の行数（定数と変数のまとまりは 1 行、メソッドは数えない）:

| パッケージ | 変更前 | 変更後の見込み |
| --- | --- | --- |
| gobworker | 59 | 52 |
| dynamostore | 3 | 3 |
| sqsqueue | 6 | 5 |
| ecsprotect | 4 | 3 |
| memqueue | 5 | 4 |
| memstore | 2 | 2 |
| 合計 | 79 | 69 |

行数はまとまりを 1 行に数えるので、減り方が小さく見える。トップレベルの識別子を 1 つずつ数えると、gobworker は 85 から 62 に減る見込み。公開型のメソッドは、全パッケージで 66 から 56 に減る見込み。実装後に同じ方法で数え直して報告する。

### hakomichi 側の変更

1. go.mod の gobworker を新しい版に上げる。push までは replace で手元を指し、replace はコミットしない。
2. import パスを `github.com/sasaron/gobworker/pkg/...` に変える。
3. v0.2.0 の API に移す。
   - ScheduleDef → Period、ScheduleSpec → ScheduledFunc、Schedule → ScheduledJobs、AddSchedule → AddScheduledFunc、AddJobSchedule → AddScheduledJobs
   - Deps は Config（キュー 1 つ、Registries にサービスの登録 1 つ）と OpenQueue で組む。job.Codec を Codec と RunCodec の両方に渡す
   - TriggerEnv は Periods、RunCodec、Dispatcher で組み、RerunEnv は Config、RunCodec、Dispatcher で組む
4. job に、Codec で符号化して自分のサービスのキューへ送る Dispatcher を足す。キューは最初の送信で開き、検査で拒んだ Trigger と Rerun はキューを開かない（今の openQueue と同じ振る舞い）。
5. IsTrigger を worker に自分で持つ。
6. 使っていない別名（job.ErrExists、job.ErrConflict、worker.ErrFinished）を消す。
7. 試験で sqsqueue の上限の定数をやめ、memqueue の既定の上限と `Limits()` を使う。

## 6. 検討した代替案と却下理由

- 型の定義を pkg/ に実体で置き、実装を internal/ に置く。却下。internal の実装が pkg の型の非公開のフィールド（Registry の登録の表、Task の lease や recorder）を読めなくなり、読むための公開のメソッドが増える。
- ドライバを pkg/ に実体で置く。却下。試験だけが使う識別子を公開から外すには、試験の書き換えが要る。
- 別名を使わず、pkg/ に新しい型を定義して internal の型と相互に変換する。却下。Item、Task、Registry のように internal とやり取りする型が多く、変換の層がループのたびに要る。
- NewTask と Recorder を公開から外し、hakomichi のハンドラの試験を、メモリのキューとストアで受信のループを回す試験に書き換える。却下。NewTask を使う試験が 6 ファイルあり、止める合図を渡す試験（ErrReleased の経路）をループ越しに作るのが難しい。
- Parallel を hakomichi に移す。却下。止める合図の後に新しい i を始めない、という Task の停止の契約に結び付いた部品で、#18 で直した競合の試験も gobworker にある。Task.Step と同じく gobworker の責務とする。
- hakomichi も NewDispatcher を使う。却下（5 章の表）。

## 7. リスクと未決事項

- 別名にした型のフィールドとメソッドは pkg/ の `go doc` に出ない。説明は internal 側の doc comment が持つ。pkg.go.dev で利用者が読みにくくなる。
- hakomichi のコミットは、gobworker の新しい版が push されてタグが付くまで、replace なしではビルドできない。新しいタグ名（v0.3.0 を想定）は未決で、push の前に決める。
- gobworker の push と PR、hakomichi の push と PR は、実装後にユーザに確かめてから行う。

## 8. 検証方法

1. gobworker で次が通る。
   - `go vet ./...`
   - `go test ./...`
   - `go test -race -short ./...`
   - `go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.15.0 run`
2. internal/worker と pkg/gobworker の依存に AWS のモジュールがない。`go list -deps ./internal/worker ./pkg/gobworker | grep aws-sdk` が何も出さない。
3. pkg/ の各パッケージが internal の同名のパッケージと pkg/gobworker 以外のモジュール内パッケージを import していない。`go list -f '{{.ImportPath}} {{.Imports}}' ./...` で確かめる。
4. 変更前と変更後で、pkg/ の下（変更前はルートとドライバ）の `go doc -short` の行数を同じ方法で数える。
5. hakomichi で replace を付けて `go build ./...` と `go test ./...` が通る。
