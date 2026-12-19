# NexusFlow Python SDK Extension (`extensions/python`)

Opt-in `nanobind` extension exposing NexusFlow's C++14 pipeline runtime to Python,
including custom Python `Module` subclasses and JSON/YAML graph construction.

## Build (Linux GCC / Clang)

```bash
python3 -m pip install nanobind pytest numpy
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DNEXUSFLOW_EXTENSIONS=python
cmake --build build --target _nexusflow -j$(nproc)
PYTHONPATH=build/extensions/python/python pytest extensions/python/tests -v
```

## Benchmark

```bash
PYTHONPATH=build/extensions/python/python python3 extensions/python/benchmarks/bench_python_sdk.py --repeats 3
```

## Build (Windows MSVC)

```powershell
python -m pip install nanobind pytest numpy
cmake -S . -B build -G "Visual Studio 17 2022" -A x64 -DCMAKE_BUILD_TYPE=Release -DNEXUSFLOW_EXTENSIONS=python
cmake --build build --config Release --target _nexusflow --parallel 16
```

## Test

```powershell
$env:PYTHONPATH = "build/extensions/python/python"
pytest extensions/python/tests -v
```
