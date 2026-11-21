# easy-agent

用自然语言定义模型节点，用 `Graph` 连接节点和子图，控制分支、预算与审批。SQLite 检查点支持续跑、重放和分叉。

Python 3.10 或以上版本，在仓库根目录安装。

```bash
python -m pip install -e .
```

```python
from easy_agent import Graph, Info, Node

graph = Graph(env_file="../model.env")
graph.summary = Node("用一句话概括输入，保留时间和地点。")
print(graph.run([Info("周三上午十点在三楼会议室开会。")])[0].text)
```

模型账户在图上配置一次，`model.env` 的字段见 [使用指南](GUIDE.md)。

[LangGraph 对照](compare.md) · [实验报告](docs/experiments.md) · [问题清单](docs/issues.md)
