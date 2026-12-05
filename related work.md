# Related work – "Can LLMs Write Big Data Jobs?"

Collected 2026-11-18 from web searches. Mostly abstracts and search snippets only — **read the full paper before quoting any number**.
"Use" = how we use it in our paper.

## A. MapReduce vs Spark (performance)

| Year | Paper | Key finding | Use |
|---|---|---|---|
| 2004 | Dean & Ghemawat, *MapReduce: Simplified Data Processing on Large Clusters*, OSDI (general knowledge, not checked) | Original MapReduce paper | Background |
| 2009 | Pavlo et al., *A Comparison of Approaches to Large-Scale Data Analysis*, SIGMOD — [PDF](https://pubs.dbs.uni-leipzig.de/cloud/sites/cloud.pubs.dbs.uni-leipzig.de/files/p165-pavlo.pdf) | Parallel DBMSs faster and less code than MapReduce, but slower to load and tune | Method model: same tasks + performance + lines of code |
| 2012 | Zaharia et al., *Resilient Distributed Datasets*, NSDI (general knowledge, not checked) | Original Spark RDD paper | Background |
| 2015 | Shi et al., *Clash of the Titans: MapReduce vs. Spark for Large Scale Data Analytics*, PVLDB 8 — [PDF](https://www.vldb.org/pvldb/vol8/p2110-shi.pdf) | Spark >10× faster overall, but MapReduce ~2× faster on Sort | Classic comparison; shows MapReduce can still win some tasks |
| 2015 | Ivanov & Beer, *Evaluating Hive and Spark SQL with BigBench* — [arXiv:1512.08417](https://arxiv.org/abs/1512.08417) | Hive (MapReduce) vs Spark SQL on 30 queries | Workload/benchmark design |
| ~2020 | Ahmed et al., *A comprehensive performance analysis of Apache Hadoop and Apache Spark… using HiBench* — [Massey](https://mro.massey.ac.nz/server/api/core/bitstreams/59badb0d-fe04-40dc-b32b-4aeb0a33698c/content) | Tuning gave up to 2× (WordCount) and 14× (TeraSort) speedups | Shows config matters → we fix and report configs |
| 2021 | *An Experimental and Comparative Benchmark* — [arXiv:2112.10134](https://arxiv.org/pdf/2112.10134) | HiBench + CPU/memory/disk profiling; Spark better on all workloads | Resource-usage metrics idea |
| 2022 | Tekdogan & Cakmak, *Benchmarking Apache Spark and Hadoop MapReduce on Big Data Classification* — [arXiv:2209.10637](https://arxiv.org/abs/2209.10637) | Spark ~5× faster training; Spark degrades on larger input; extra nodes help Spark more; MapReduce 2–3% better accuracy | Closest recent MR-vs-Spark benchmark |
| 2024 | Utami & Astuti, *Comparison of Hadoop MapReduce and Apache Spark…*, JAIC — [link](https://jurnal.polibatam.ac.id/index.php/JAIC/article/view/8557) | Spark usually faster; Hadoop better on small jobs/low memory. Data only 3–260 MB | Recent; our 1–10 GB is bigger |
| 2024 | *Performance Comparison of Apache Spark and Hadoop for ML-based iterative GBTR* — [ResearchGate](https://www.researchgate.net/publication/379797550_Performance_Comparison_of_Apache_Spark_and_Hadoop_for_Machine_Learning_based_iterative_GBTR_on_HIGGS_and_Covid-19_Datasets) | Spark 1.5–2× faster, up to ~40× on small data; gap shrinks with size | Supports "data size matters" |
| 2025 | Borodii et al., *Comparative analysis of large data processing in Apache Spark using Java, Python and Scala* — [arXiv:2510.19012](https://arxiv.org/abs/2510.19012) | Python fastest on small files; Scala/Java on large joins | Justifies PySpark choice; language affects runtime |

## B. Docker / small clusters

| Year | Paper | Key finding | Use |
|---|---|---|---|
| 2017 | Jlassi & Martineau, Hadoop on containers — [Springer](https://rd.springer.com/chapter/10.1007/978-3-319-62594-2_13) | Docker better performance and energy than VMs | Docker is a valid testbed |
| 2017 | Intel/BlueData white paper — [link](https://insidehpc.com/white-paper/big-data-workloads/) | Containerised Hadoop ≈ bare metal (vendor study) | Same |
| 2019 | Containerised Spark on Raspberry Pi cluster — [SciTePress](https://www.scitepress.org/Papers/2019/76950/76950.pdf) | Docker Hadoop+Spark on cheap hardware | Small-cluster precedent |
| 2022 | *Clustered Single-Board Devices with Docker Container Big Stream Processing Architecture*, CMC 73(3) — [ScienceDirect](https://www.sciencedirect.com/org/science/article/pii/S1546221822000686) | Containerised Hadoop+Spark on Raspberry Pis; Spark lower latency | Small-cluster precedent (2022) |
| 2024 | *Experimental Assessment of Containers Running on Top of Virtual Machines* — [arXiv:2401.07539](https://arxiv.org/pdf/2401.07539) | Summarises container vs VM results for Spark | Threats to validity |
| n.d. | *Apache Spark Benchmarking on Local Cluster with Docker* — [PDF](https://possenalain.github.io/files/Apache_Spark_Benchmarking_on_Local_Cluster_with_Docker.pdf) | Spark WordCount on Docker Compose, varying workers/cores/memory | Almost our setup (Spark only) |

## C. Developer effort / usability

| Year | Paper | Key finding | Use |
|---|---|---|---|
| 2013 | *Network Traffic Analysis: Hadoop Pig vs Typical MapReduce* — [arXiv:1312.5469](https://arxiv.org/abs/1312.5469) | WordCount ~130 lines MapReduce vs 5 in Pig; similar runtime | Lines-of-code data point |
| 2018 | Akil, Zhou & Röhm, *On the Usability of Hadoop MapReduce, Apache Spark & Apache Flink for Data Science* — [arXiv:1803.10836](https://arxiv.org/abs/1803.10836) | Classroom usability study across the three | Closest human-effort study |
| 2023 | Peng et al., *The Impact of AI on Developer Productivity: Evidence from GitHub Copilot* — [arXiv:2302.06590](https://arxiv.org/abs/2302.06590) | RCT: Copilot group finished an HTTP server task 55.8% faster | Motivation: AI changes developer effort |

## D. LLM code generation – correctness and efficiency (general)

| Year | Paper | Key finding | Use |
|---|---|---|---|
| 2022 | Lai et al., *DS-1000: A Natural and Reliable Benchmark for Data Science Code Generation* (ICML 2023) — [arXiv:2211.11501](https://arxiv.org/abs/2211.11501) | 1,000 problems over 7 Python data libraries; best (Codex-002) 43.3% | Data-science code-gen baseline; no Spark |
| 2022 | Yin et al., *Natural Language to Code Generation in Interactive Data Science Notebooks* (ARCADE) — [arXiv:2212.09248](https://arxiv.org/abs/2212.09248) | 1,082 pandas problems from notebooks | Same; pandas only |
| 2023 | Liu et al., *Is Your Code Generated by ChatGPT Really Correct?* (EvalPlus, NeurIPS) — [arXiv:2305.01210](https://arxiv.org/abs/2305.01210) | More tests cut pass@k by up to 19.3–28.9% | Method: compare outputs strictly, not "it ran" |
| 2023 | Li et al., *BIRD: Can LLM Already Serve as a Database Interface?* (NeurIPS) — [arXiv:2305.03111](https://arxiv.org/abs/2305.03111) | 95 DBs, 33.4 GB; ChatGPT 40.08% vs human 92.96%; introduced **Valid Efficiency Score** (speed of *correct* SQL) | Our runtime-of-LLM-code metric is like VES, but for MR/Spark |
| 2023 | Shypula, Madaan et al., *Learning Performance-Improving Code Edits* (PIE, ICLR 2024) — [arXiv:2302.07867](https://arxiv.org/abs/2302.07867) | LLMs can speed up C++ programs (~6.9× with GPT-3.5) | Related: LLMs and code speed |
| 2023 | *Unmasking the giant: ChatGPT's proficiency in coding algorithms and data structures* — [arXiv:2307.05360](https://arxiv.org/abs/2307.05360) | ChatGPT correctness, quality, runtime errors on many problems | General ChatGPT coding evaluation |
| 2024 | Huang et al., *EffiBench* (NeurIPS 2024) — [arXiv:2402.02037](https://arxiv.org/abs/2402.02037) | GPT-4 code ~3.12× slower than human solutions on average; up to 13.89× time | **Key support**: LLM code is often slower → worth measuring on clusters |
| 2025 | *EffiBench-X* (NeurIPS 2025) — [arXiv:2505.13004](https://arxiv.org/abs/2505.13004) | Best model ~62% of human efficiency; worse in Java than Python | Predicts LLM MapReduce (Java) may be weaker than PySpark |

## E. LLMs for data engineering / big-data code (closest to us)

| Year | Paper | Key finding | Use |
|---|---|---|---|
| 2024 | Bhatia et al., *Verified Code Transpilation with LLMs* (NeurIPS 2024) — [arXiv:2406.03003](https://arxiv.org/abs/2406.03003) | Sequential Java → MapReduce-style Spark with correctness proofs; 44/45 solved | Only work touching MapReduce-style code |
| 2025 | Jin et al., *ELT-Bench* — [arXiv:2504.04808](https://arxiv.org/abs/2504.04808) | Best agent builds only 3.9% of data models correctly | LLMs struggle with pipelines |
| 2025 | *KramaBench* — [arXiv:2506.06541](https://arxiv.org/abs/2506.06541) | 104 data-to-insight pipeline tasks over data lakes | Related benchmark |
| 2025 | *AutoStreamPipe* — [arXiv:2510.23408](https://arxiv.org/abs/2510.23408) | LLM agents generate stream-processing pipelines | Related (streaming) |
| 2026 | Ye et al., *Beyond Text-to-SQL: Can LLMs Really Debug Enterprise ETL SQL?* — [arXiv:2601.18119](https://arxiv.org/abs/2601.18119) | ~30 LLMs; best ~36%, most <20% | LLMs weak on long data-pipeline SQL |
| 2026 | Meng et al., *DataClawEval* — [arXiv:2607.28033](https://arxiv.org/abs/2607.28033) | 100 tasks, PySpark/HiveSQL/Trino/Flink/MySQL, 16 agents, best 74.9; correctness only | **Closest work** – must cite and contrast |
| 2026 | Kothari, *ArrivalBench* — [arXiv:2610.02363](https://arxiv.org/abs/2610.02363) | 7–79% of "correct" agent pipelines wrong on re-execution | Run LLM code several times |

## Our gap (one sentence for the paper)
Prior work compares MapReduce and Spark with hand-written code only (A), and LLM studies check correctness of general, SQL or PySpark code but not Hadoop MapReduce, and not the runtime of generated big-data jobs on a real cluster (D, E). We do both, on a small Docker cluster.
