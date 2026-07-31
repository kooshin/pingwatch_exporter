# pingwatch_exporter

`pingwatch_exporter` は、IPv4/IPv6 の ICMP Echo プローブを毎秒非同期に送信し、
固定された UTC 1 分間のパケットロス率と平均 RTT を変更不可能なサンプルとして
公開する Linux 専用の Prometheus Exporter です。

ネットワーク上の損失（`timeout`）と Exporter 側の問題による観測欠落
（`missing`）を明確に区別します。完了した 1 分間のメトリクスには、その UTC
分の開始時刻が Prometheus のサンプルタイムスタンプとして付与されるため、
Grafana でネットワーク影響が発生した時刻を分単位で確認できます。

## クイックスタート

```bash
docker compose up --build
```

Prometheus は <http://localhost:9090>、Grafana は
<http://localhost:3000>（`admin` / `admin`）、Exporter のメトリクスは
<http://localhost:9427/metrics> で確認できます。

Grafana には、5,000 エンドポイント規模での運用を想定した 4 つの
ダッシュボードが自動登録されます。

- **PingWatch 全体監視**: Exporter の状態、グループ別集計、損失率・`missing`・
  RTT の上位 100 件を表示します。5,000 エンドポイントの時系列を一度に描画せず、
  異常の発見に必要な系列だけに制限します。
- **PingWatch エンドポイント詳細**: グループ、ホスト名、ターゲット、アドレス、
  ファミリーを選択し、1 エンドポイントの損失率、プローブ結果、RTT、
  Up/Down 履歴を表示します。
- **PingWatch 条件別比較**: グループ、ホスト名、ターゲット、アドレス、
  ファミリーを複数選択し、対象ごとの損失率とRTTを条件内の加重平均と
  並べて比較します。
- **PingWatch インシデント分析**: IPv4/IPv6別の損失率、同時損失の割合、
  ネットワーク損失とExporter側の`missing`、スケジューラー遅延・送信エラーを
  並べ、影響範囲と原因を切り分けます。

全体監視のランキング表でホスト名をクリックすると、対象ラベルと表示期間を
引き継いでエンドポイント詳細へ移動できます。上位 100 件に含まれない対象も、
詳細画面上部の検索可能な選択欄から参照できます。

付属の監視対象には、パブリック DNS の Anycast IP アドレスを使用しています。
環境で外向きの ICMP 通信が遮断されている場合は、
`examples/docker/targets/smoke.csv` を置き換えてください。

## ビルドと検証

Go 1.26 以降が必要です。

```bash
go build ./cmd/pingwatch_exporter
go test ./...
go vet ./...

./pingwatch_exporter \
  --config.file=examples/pingwatch.yaml \
  --config.check

./pingwatch_exporter \
  --config.file=examples/pingwatch.yaml \
  --config.check \
  --config.resolve \
  --config.check-sockets
```

最後のコマンドでは、DNS、ローカルインターフェースと送信元アドレス、実際の
ICMP データグラムソケット作成を検証します。実行には `CAP_NET_RAW` が必要に
なる場合があります。個別の FQDN を一時的に解決できない場合でも通常の起動は
継続しますが、必須の IPv4 ソケット、および設定で有効にした IPv6 ソケットを
作成できない場合は致命的エラーになります。

### CLI

| オプション | 説明 |
| --- | --- |
| `--config.file PATH` | YAML 設定ファイル。既定値は `/etc/pingwatch_exporter/config.yml` |
| `--config.check` | 設定を検証し、サーバーやスケジューラーを起動せず終了 |
| `--config.resolve` | 設定検証時に有効な FQDN を解決 |
| `--config.check-sockets` | 設定検証時に必要な ICMP ソケットを開閉して確認 |
| `--config.output text\|json` | 設定検証結果の形式。JSONには正規化設定、fingerprint、socket key、未解決FQDN、警告を含む |
| `--log.level LEVEL` | `debug`、`info`、`warn`、`error`。既定値は `info` |
| `--log.format json\|text` | ログ形式。既定値は `json` |
| `--version` | バージョンとリビジョンを表示 |

`--config.resolve` と `--config.check-sockets` は `--config.check` と併用します。
設定検証の終了コードは、成功が `0`、設定または引数のエラーが `1`、未解決
FQDN やソケット作成など環境上の問題が `2` です。通常起動は一部の FQDN が
解決できなくても継続しますが、明示的な `--config.resolve` はその状態を診断
エラーとして終了コード `2` で報告します。

## ローカル負荷試験

Linux の network namespace と veth を使い、外部ネットワークへパケットを
送らずに最大 8,000 個の仮想 IPv4 エンドポイントを再現できます。まず一般
ユーザーでバイナリをビルドし、ネットワーク設定に必要な部分を含む試験
スクリプトを root で実行します。

```bash
make build
sudo ./scripts/local-load-test.sh
```

デフォルトでは 5,000 エンドポイントを 10 分間、損失なしで試験します。
ローカルでは、必要に応じて24時間の受入試験や、応答パケットへの損失・遅延注入も
指定できます。GitHub Actionsの定期負荷試験は実行時間と利用枠を抑えるため5分です。

```bash
sudo ./scripts/local-load-test.sh --duration 24h
sudo ./scripts/local-load-test.sh --duration 30m --loss 1% --delay 10ms
```

スクリプトは設定とターゲット CSV を一時生成し、30 秒ごとの Ready 状態、
エンドポイント数、pending 数、スケジュール漏れ、送信エラー、RSS、CPU 時間、
goroutine 数を CSV に保存します。同じ指標の進捗状況と公開ウィンドウの遅延を
実行中の標準出力へ 1 分間隔で表示します。終了時には Exporter を停止して一時的な
network namespace、veth、経路を削除し、結果ディレクトリのパスを表示します。
中断などでネットワーク設定が残った場合は次のコマンドで削除できます。

終了判定では Ready 状態、エンドポイント初期化、スケジュール漏れ、送信エラー、
`missing`、不明な Reply に加え、最新の完全な 1 分に全エンドポイントが含まれ、
各エンドポイントの結果合計が 59～61 件であることを検証します。結果は実際の
送信時刻の UTC 分へ帰属するため、分境界付近の送信遅延によって公称値の
`エンドポイント数 × 60` から数件ずれる場合があります。損失・遅延を指定しない
試験では `timeout` も 0 でなければ合格になりません。

```bash
sudo ./scripts/local-load-test.sh --cleanup
```

## 設定

メインの YAML は厳密にデコードされ、未知のフィールドはエラーになります。
各 YAML グループは 1 つのターゲットファイルを参照します。拡張子により
`.csv`、`.yaml`、`.yml`、`.json`を判定します。CSV には次の列が必要です。

```csv
enabled,hostname,target
true,router-a,192.0.2.1
true,router-b,router-b.example.net
```

追加の CSV 列は Prometheus ラベルになります。空でない CSV の値は同名の YAML
グループラベルを上書きし、空の値は YAML の値を継承します。`group` は予約済み
のため、CSV には指定できません。IPv6 はデフォルトで無効です。次の設定で有効に
できます。

YAML/JSONターゲットファイルは配列をルートとし、`hostname`と`target`を必須、
`enabled`を任意（省略時`true`）とします。カスタムラベルは`labels`に記述します。

```yaml
- hostname: router-a
  target: 192.0.2.1
  labels:
    site: tokyo
- enabled: false
  hostname: router-b
  target: router-b.example.net
```

```json
[
  {
    "hostname": "router-a",
    "target": "192.0.2.1",
    "labels": {"site": "tokyo"}
  }
]
```

YAML/JSONでも空のラベル値はグループラベルを継承します。未知フィールド、
重複キー、文字列以外のラベル名・値は設定エラーです。

```yaml
icmp:
  socket_mode: datagram
  ipv6_enabled: true
```

初期リリースの完全な設定スキーマは
[examples/pingwatch.yaml](examples/pingwatch.yaml) を参照してください。設定ファイルと
ターゲットファイルの変更は定期的に確認され、トランザクションとして再読み込みされます。
`SIGHUP` でも再読み込みを要求できます。

HTTPサーバーのlisten、timeout、同時スクレイプ数は安全な動的切替ができないため、
これらを変更したリロードは拒否されます。設定を反映するにはプロセスを再起動して
ください。その他の変更は、新しいソケットとプローブ世代を準備できた場合だけ
トランザクションとして切り替わります。

JSON形式の設定診断は、自動デプロイ前の検査にも利用できます。

```bash
./pingwatch_exporter \
  --config.file=examples/pingwatch.yaml \
  --config.check --config.resolve --config.output=json
```

## 主なメトリクス

- `pingwatch_loss_ratio`: 直近の完了した UTC 1 分間における
  `timeout / (success + timeout)`。有効なプローブがない場合は出力しません。
- `pingwatch_probes{result="success|timeout|missing"}`: 固定された 1 分間の
  結果別プローブ数。
- `pingwatch_rtt_avg_seconds`: 成功したプローブの平均 RTT。成功が 0 件の場合は
  出力しません。
- `pingwatch_target_up` と `pingwatch_initialized`: 現在のエンドポイント状態。
- `pingwatch_window_start_seconds`: 直近に公開した UTC 分の開始時刻。
  `time() - pingwatch_window_start_seconds > 180` で更新停止を検出できます。
- `pingwatch_config_consecutive_reload_failures` と
  `pingwatch_config_last_reload_failure_seconds`: リロード障害の継続状態。
- `pingwatch_dns_updates_rejected_total`: endpoint上限または世代起動失敗で拒否した
  DNS更新。
- `pingwatch_fatal_overloads_total`: Replyを失う可能性がある内部過負荷により
  fail-closed停止した回数。
- `pingwatch_queue_depth{queue="tracker|result"}`: bounded queueの現在深度。

Prometheus は `honor_timestamps: true` を指定し、30 秒間隔でスクレイプすることを
推奨します。Exporter が保持するのは直近に確定した 1 分間だけであるため、
履歴の永続化は Prometheus が担います。

## HTTP エンドポイント

- `/metrics`: Prometheus メトリクスを返します。同時リクエスト数が
  `server.max_concurrent_scrapes` を超えた場合は、待機させず HTTP 503 を返します。
- `/healthz`: HTTP プロセスの生存確認です。生存中は HTTP 200 を返します。
- `/readyz`: アクティブなスケジューラーが動作し、現在の設定で必要な全 ICMP
  ソケットが正常な場合に専用の readiness 状態から HTTP 200 を返します。
  それ以外は HTTP 503 を返します。

## Linux での運用

初期リリースではデフォルトのルーティングテーブルのみを使用します。VRF、
ネットワーク名前空間、IPv6 リンクローカルの監視対象、集計状態の永続化は
対象外です。chrony または同等の NTP 実装でホストの時刻を同期してください。

systemd で運用する場合は、バイナリを
`/usr/local/bin/pingwatch_exporter` に配置し、設定例を
`/etc/pingwatch_exporter` 以下にコピーして、
`examples/systemd/pingwatch-exporter.service` をインストールしてください。
サービス例は専用の `pingwatch` ユーザーとグループで実行し、起動前に設定と
必要な ICMP ソケットを検証します。環境によって ICMP データグラムソケットや
`SO_BINDTODEVICE` に必要となる `CAP_NET_RAW` のみを付与しています。設定変更後は
`systemctl reload pingwatch-exporter` で `SIGHUP` を送り、トランザクションとして
再読み込みできます。

## リリースとアップグレード

Git tag `v*`をpushすると、GitHub ActionsがLinux amd64/arm64の静的バイナリ、
checksum、SBOM、GitHub Release、multi-architecture OCIイメージを生成します。
OCIイメージはGitHub OIDCを使ってkeyless署名され、秘密鍵は使用しません。

ダウンロードした成果物は`checksums.txt`で検証してください。OCIイメージは
次のように署名を検証できます（repository名とtagは実際の値に置き換えます）。

```bash
cosign verify \
  --certificate-identity-regexp='https://github.com/.+/.github/workflows/release.yml@refs/tags/v.+' \
  --certificate-oidc-issuer=https://token.actions.githubusercontent.com \
  ghcr.io/OWNER/pingwatch_exporter:VERSION
```

アップグレード前には新しいバイナリで`--config.check --config.resolve
--config.check-sockets`を実行します。systemdでは旧バイナリを残したまま停止、
差し替え、起動し、`/readyz`と`pingwatch_window_start_seconds`を確認します。
問題があればサービスを停止して旧バイナリへ戻します。集計状態は永続化しない
ため、アップグレードまたはロールバック直後の部分UTC分は公開されません。
