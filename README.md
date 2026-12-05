# 桥梁结构监测数据总线服务

接收各桥址传感器上报的位移、应变与振动数据，按桥梁分段和采集周期归集，将分析批次结果推送至第三方评估平台。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 第三方评估回执核对

投递按 *目标平台 + 批次编号* 关联到外部确认号。另一个平台为同名批次出具的确认号不能使这笔投递结案。

- `GET /api/dispatch/receipts/view`：按目标平台展示有回执或超时未确认的批次，并列出每次领取/补发的出站状态、结果和核查待办。
- `POST /api/dispatch/receipts`：登记第三方确认号与内容。同一平台同一确认号只产生一项核对结果；重复相同内容沿用该结果，内容不一致时两份内容都保留在同一核对结果下，并生成冲突核查待办。
- `POST /api/dispatch/receipts/{verification_id}/handoff`：把核对结果交给重试队列（幂等）。交给重试队列后不再发放未领取的 J6。
- `GET /api/dispatch/receipts/checks`、`POST .../checks/claim`、`POST .../checks/{check_id}/return`：领取并交回核查待办。原执行方可凭原租约 token 直接交回，或由下一班值班员领取。
- `GET /api/dispatch/retry-queue`：重试队列已接收的评估回执核对单。

发送结果不明的 J5 必须按原请求核实：只能由原执行方交回核查结果，或成为下一班可领取的回执核查待办；两条路都不会再发原报告。补发（J6）已进入发送步骤时，即使回执已确认，也会保留核查待办（`J6_INFLIGHT`），接班时能看到其是否出站及最终结果。
