# Multi-threaded Concurrent Ticketing System

![Main Interface](Images/主界面.png)

<div align="center">

![Python](https://img.shields.io/badge/Python-3.10+-blue)
![Streamlit](https://img.shields.io/badge/Streamlit-1.28+-red)
![Threading](https://img.shields.io/badge/Concurrency-MultiThreads-green)
![License](https://img.shields.io/badge/License-MIT-yellow)

</div>

---

## Overview

This project implements a **Multi-threaded Concurrent Ticketing Processing System** as a comprehensive practice for the **Operating Systems Course Design**. The system fulfills six required functions: **`IniList()`** initialization, **`Insert()`** ticket purchase, **`Erase()`** ticket refund, **`Modify()`** ticket rescheduling, **`Find()`** lock-free order query, and **`Print()`** lock-free order printing. It comprehensively covers six core knowledge areas of operating systems:

| Knowledge Area | Implementation |
|----------------|----------------|
| **Process/Thread Management** | `threading.Thread` multi-threaded concurrent execution |
| **Synchronization & Mutual Exclusion** | `Lock` + `Semaphore` two-tier lock protecting critical sections |
| **Deadlock Prevention** | Fixed-order locking strategy (sorted by session ID) |
| **Producer-Consumer Problem** | `Condition` + `BlockingQueue` blocking queue simulation |
| **Scheduling Algorithms** | Fixed partition vs Variable partition (`ThreadPoolExecutor`) |
| **File I/O** | CSV data persistence, import and export |

---

## Screenshots

### Producer-Consumer Simulation

![Producer-Consumer Simulation](Images/生产者-消费者仿真.png)

*Blocking queue length time-series and consumer processing performance metrics.*

### Multi-experiment Comparison Under Long Runs

![Multi-experiment Comparison](Images/长时间运行下的多实验对比.png)

*Cross-comparison of thread count, total latency, speedup, and throughput across multiple experiments, with automatic optimal thread count recommendation.*

---

## Installation

This project requires **Python 3.10+**. One-command install & launch:

```bash
pip install streamlit pandas
streamlit run main.py
```

> `request_data/` and `experiment_result/` directories are created automatically at runtime.

---

## Further Improvements

While it implements the core functional framework of a multi-threaded system, there is still room for optimization and expansion. Fork, contribute, and Star are welcome!
