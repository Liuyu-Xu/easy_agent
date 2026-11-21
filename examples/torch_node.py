"""Run a batched tensor search inside a regular Easy Agent node."""

from argparse import ArgumentParser
from statistics import median
from tempfile import TemporaryDirectory
from threading import Lock
from time import perf_counter

import torch

from easy_agent import Graph, Info, Node


class TensorSearch(Node):
    def __init__(self, vectors, device, *, capture_batch=None):
        super().__init__()
        self.device = device
        self.vectors = vectors.to(device)
        self.capture = None
        if capture_batch is not None:
            self._capture(capture_batch)

    def _search(self, queries):
        return (queries @ self.vectors.T).topk(5).indices

    @torch.inference_mode()
    def _capture(self, batch_size):
        device = self.vectors.device
        self.queries = self.vectors.new_zeros((batch_size, self.vectors.shape[1]))
        current = torch.cuda.current_stream(device)
        warmup = torch.cuda.Stream(device=device)
        warmup.wait_stream(current)
        with torch.cuda.stream(warmup):
            for _ in range(3):
                self._search(self.queries)
        current.wait_stream(warmup)
        self.capture = torch.cuda.CUDAGraph()
        with torch.cuda.graph(self.capture, stream=warmup):
            self.matches = self._search(self.queries)
        self.capture_lock = Lock()

    @torch.inference_mode()
    def process(self, info):
        device = "cpu" if self.capture is not None else self.device
        queries = torch.tensor(info.data, dtype=self.vectors.dtype, device=device)
        if self.capture is not None and queries.shape == self.queries.shape:
            with self.capture_lock:
                self.queries.copy_(queries)
                self.capture.replay()
                return Info(self.matches.cpu().tolist())
        return Info(self._search(queries.to(self.device)).cpu().tolist())


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--capture", action="store_true", help="对固定批形状比较 CUDA Graph 提交")
    args = parser.parse_args()
    random = torch.Generator().manual_seed(2026)
    vectors = torch.randn(65536, 256, generator=random)
    queries = [Info(torch.randn(32, 256, generator=random).tolist()) for _ in range(4)]
    modes = [("cpu", "cpu", None)]
    if torch.cuda.is_available():
        modes.append(("cuda", "cuda", None))
        if args.capture:
            modes.append(("cuda-graph", "cuda", 32))
    with TemporaryDirectory() as logs:
        runners = []
        for name, device, size in modes:
            graph = Graph(log_dir=logs)
            graph.search = TensorSearch(vectors, device, capture_batch=size)
            runners.append((name, graph, []))
        for sample in range(29):
            query = queries[sample % len(queries)]
            expected = None
            order = runners if sample % 2 == 0 else reversed(runners)
            for _, graph, timings in order:
                started = perf_counter()
                result, = graph.run([query])
                if sample >= 4:
                    timings.append((perf_counter() - started) * 1000)
                if expected is None:
                    expected = result.data
                elif result.data != expected:
                    raise AssertionError("检索结果不同")
        for name, _, timings in runners:
            print(f"{name:10} {median(timings):7.2f} ms  32 条查询，每条 5 个匹配")


if __name__ == "__main__":
    main()
