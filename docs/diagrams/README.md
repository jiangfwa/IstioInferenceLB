# 图源文件

这三张图用 [archify](https://github.com/tt-a1i/archify) 生成：JSON 是唯一事实来源，HTML 是可交互版本，PNG 给 README 用。

| JSON | 说明 | 产物 |
|---|---|---|
| `01-principle.json` | 原理：一次请求怎么被选到某个 Pod | `../images/01-principle.png` + `01-principle.html` |
| `02-sequence.json` | 时序：header 阶段选点、body 阶段回显 | `../images/02-sequence.png` + `02-sequence.html` |
| `03-deploy.json` | 部署：kind 集群里的对象与数据流 | `../images/03-deploy.png` + `03-deploy.html` |

改图流程（`ARCHIFY` 指向本地 archify 仓库）：

```bash
ARCHIFY=~/.agents/skills/archify

# 1) 校验布局（showcase 会检查交叉、标签遮挡）
node "$ARCHIFY/bin/archify.mjs" validate architecture 01-principle.json --quality showcase

# 2) 出可交互 HTML
node "$ARCHIFY/bin/archify.mjs" deliver architecture 01-principle.json 01-principle.html --quality showcase

# 3) 抽内联 SVG 截 2x PNG（需要本机 Chrome）
../../../docs/scripts/svg2png.sh 01-principle.html 1180 700 ../images/01-principle.png
```

踩过的两个坑：

- 组件的 `variant` 字段不存在，连接才有；连接的 `variant` 只有 `default / emphasis / security / dashed`，没有 `return`（那是 sequence 专有）。
- 显式写 `fromSide` / `toSide` 很容易和自动折线冲突（`endpoint-side-direction`）。先不写，让布局自动决定，再按诊断微调 `labelDy`。
