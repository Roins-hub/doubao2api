# 多阶段构建：最终镜像仅包含单个静态 Go 网关二进制 + 根证书
FROM golang:1.22-alpine AS builder
WORKDIR /src
COPY go.mod ./
COPY cmd/ ./cmd/
COPY internal/ ./internal/
COPY config.example.json ./
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/doubao2api ./cmd/server
# 生成容器自动初始化模板：保留完整模型与上游配置，但清空 api_keys 避免对外暴露固定示例密钥
RUN printf '%s\n' \
      'package main' \
      'import ("encoding/json"; "os")' \
      'func main() {' \
      '  b, err := os.ReadFile("/src/config.example.json"); if err != nil { panic(err) }' \
      '  var m map[string]any; if err := json.Unmarshal(b, &m); err != nil { panic(err) }' \
      '  m["api_keys"] = []string{}' \
      '  out, err := json.MarshalIndent(m, "", "  "); if err != nil { panic(err) }' \
      '  if err := os.WriteFile("/out/config.default.json", append(out, 10), 0644); err != nil { panic(err) }' \
      '}' > /tmp/mkcfg.go \
    && go run /tmp/mkcfg.go \
    && rm -f /tmp/mkcfg.go

FROM alpine:3.21
RUN apk add --no-cache ca-certificates tzdata
ENV TZ=Asia/Shanghai
WORKDIR /app
COPY --from=builder /out/doubao2api /app/doubao2api
COPY --from=builder /out/config.default.json /app/config.default.json
COPY config.example.json /app/config.example.json
# 首次启动时若挂载卷中尚未创建配置文件，自动使用清空 api_keys 的默认模板初始化（需在面板生成业务密钥）
RUN printf '#!/bin/sh\nset -e\nif [ "$#" -eq 0 ]; then\n  cfg="${DOUBAO2API_CONFIG:-/data/config.json}"\n  if [ ! -f "$cfg" ]; then\n    mkdir -p "$(dirname "$cfg")"\n    cp /app/config.default.json "$cfg"\n    echo "initialized default config (empty api_keys) at $cfg"\n  fi\n  exec /app/doubao2api -config "$cfg"\nfi\nexec /app/doubao2api "$@"\n' > /app/entrypoint.sh \
    && chmod +x /app/entrypoint.sh
EXPOSE 8850
ENTRYPOINT ["/app/entrypoint.sh"]
