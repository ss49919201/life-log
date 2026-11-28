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
