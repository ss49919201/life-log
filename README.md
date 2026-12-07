# life-log

ヘルスチェックのみを持つ最小構成の Go Web サーバー。

## エンドポイント

| Method | Path      | Response                       |
| ------ | --------- | ------------------------------ |
| GET    | `/health` | `200 OK` `{"status":"ok"}`     |

## ローカル実行

```sh
go run ./cmd/server          # PORT 未指定時は :8080
curl localhost:8080/health
```

## Docker

```sh
docker build -t life-log .
docker run --rm -p 8080:8080 life-log
```

ポートは環境変数 `PORT` で変更できる。

## database パッケージ

学習用に自作した Bitcask 方式の KV ストア（依存ライブラリなし）。

- 追記のみのデータファイル `data.log` と、メモリ上のハッシュマップ（key → ファイル上の位置）
- `Put` / `Get` / `Delete`（削除は tombstone を追記）
- `Open` 時にファイルを走査してインデックスを再構築。書き込み途中で切れた末尾は切り詰める
- 各レコードに CRC32 を付けて破損を検知（`ErrCorrupted`）
- `Compact` で生きているレコードだけの新ファイルを作り、rename で差し替える

```go
db, _ := database.Open("./data")
defer db.Close()
db.Put([]byte("hello"), []byte("world"))
v, _ := db.Get([]byte("hello"))
```

レコード形式などの詳細は `database/record.go` と `database/db.go` のコメントを参照。
