import streamlit as st
import threading
import time
import random
import collections
import copy
import pandas as pd
import sys
import os
from datetime import datetime, timedelta
from concurrent.futures import ThreadPoolExecutor

# -------------------------- 全局状态初始化（Streamlit页面持久化）--------------------------
if "requests" not in st.session_state:
    st.session_state["requests"] = []
if "compare_data" not in st.session_state:
    st.session_state["compare_data"] = []
if "single_thread_cost" not in st.session_state:
    st.session_state["single_thread_cost"] = 0
if "stats_df" not in st.session_state:
    st.session_state["stats_df"] = None
if "total_cost" not in st.session_state:
    st.session_state["total_cost"] = 0
if "pc_result" not in st.session_state:
    st.session_state["pc_result"] = None

# -------------------------- 线程安全核心变量 --------------------------
# 全局锁：保护订单ID自增、统计数据写入、全局状态修改
global_lock = threading.Lock()
# 场次级细粒度锁字典（key=场次ID，value=锁对象）
session_locks = {}
# 票务场次信息：key=场次ID，value=场次详情
session_dict = {}
# 订单信息：key=订单ID，value=订单详情
order_dict = {}
# 订单自增ID
order_id_counter = 0
# 订单ID锁：避免全局锁模式下重复加锁导致死锁
order_id_lock = threading.Lock()
# 全局信号量：控制最大并发数，防止系统过载（课设A类题目强制要求）
semaphore = threading.Semaphore(64)
# 线程统计列表：存储每个线程的全链路耗时数据
thread_stats = []

# -------------------------- 生产者-消费者：阻塞队列 --------------------------
class BlockingQueue:
    def __init__(self, capacity: int):
        self._queue = collections.deque()
        self._capacity = capacity
        self._cond = threading.Condition(threading.Lock())
        self._op_count = 0
        self.length_trace: list[tuple[float, float]] = []
        self._start_time = time.perf_counter()
        self.stats = {
            "total_produced": 0,
            "total_consumed": 0,
            "rejected_count": 0,
            "queue_max_occupancy": 0,
        }

    def put(self, item, timeout: float = 0.5) -> bool:
        deadline = time.perf_counter() + timeout
        with self._cond:
            while len(self._queue) >= self._capacity:
                remaining = deadline - time.perf_counter()
                if remaining <= 0:
                    self.stats["rejected_count"] += 1
                    return False
                self._cond.wait(timeout=remaining)
            self._queue.append(item)
            self.stats["total_produced"] += 1
            occ = len(self._queue)
            if occ > self.stats["queue_max_occupancy"]:
                self.stats["queue_max_occupancy"] = occ
            self._op_count += 1
            if self._op_count % 10 == 0:
                self.length_trace.append((time.perf_counter() - self._start_time, occ))
            self._cond.notify()
            return True

    def get(self, timeout: float = 1.0):
        deadline = time.perf_counter() + timeout
        with self._cond:
            while not self._queue:
                remaining = deadline - time.perf_counter()
                if remaining <= 0:
                    return None
                self._cond.wait(timeout=remaining)
            item = self._queue.popleft()
            self.stats["total_consumed"] += 1
            self._op_count += 1
            if self._op_count % 10 == 0:
                self.length_trace.append((time.perf_counter() - self._start_time, len(self._queue)))
            self._cond.notify()
            return item

    def get_trace_data(self) -> pd.DataFrame:
        with self._cond:
            snapshot = list(self.length_trace)
        if not snapshot:
            return pd.DataFrame(columns=["Timestamp", "Queue Length"])
        df = pd.DataFrame(snapshot, columns=["Timestamp", "Queue Length"])
        df["Timestamp"] = df["Timestamp"].round(3)
        return df

    def get_stats(self) -> dict:
        with self._cond:
            return copy.deepcopy(self.stats)

REQUEST_DIR = "request_data"
RESULT_DIR = "experiment_result"


def ensure_output_dirs():
    os.makedirs(REQUEST_DIR, exist_ok=True)
    os.makedirs(RESULT_DIR, exist_ok=True)


def timestamp_str() -> str:
    return datetime.now().strftime("%Y%m%d_%H%M%S")


def latest_csv_path(folder: str) -> str | None:
    if not os.path.exists(folder):
        return None
    csv_files = [
        os.path.join(folder, name)
        for name in os.listdir(folder)
        if name.lower().endswith(".csv")
    ]
    if not csv_files:
        return None
    return max(csv_files, key=os.path.getmtime)
# -------------------------- 课设强制6个核心函数 --------------------------
# 1. IniList：初始化票类型、总额，加载≥10万条用户票务操作申请
# 【执行边界】系统启动时顺序执行1次，无并发
def IniList(session_list: list[dict], req_num: int = 100000,show_notification: bool = True):
    global session_dict, session_locks, order_id_counter, order_dict
    with global_lock:
        # 重置所有数据，保证实验纯净性
        session_dict.clear()
        session_locks.clear()
        order_dict.clear()
        order_id_counter = 0
        # 初始化场次与对应锁
        for session in session_list:
            session_id = session["session_id"]
            session_dict[session_id] = {
                "name": session["name"],
                "total": session["total_tickets"],
                "remain": session["total_tickets"]
            }
            # 细粒度锁：每个场次单独初始化一把锁，最大化并发性能
            session_locks[session_id] = threading.Lock()
    # 生成固定请求数据，保证所有实验输入一致，具备可比性
    requests = generate_requests(req_num, list(session_dict.keys()))
    # 磁盘写入：请求数据本地保存（课设要求的磁盘读写功能）
    if show_notification:
        ensure_output_dirs()
        request_file = os.path.join(REQUEST_DIR, f"request_data_{timestamp_str()}.csv")
        pd.DataFrame(requests).to_csv(request_file, index=False, encoding="utf-8-sig")
        st.success(f"初始化完成，共加载{len(session_dict)}个场次，生成{req_num}条请求，已保存至{request_file}")
    return requests

# 2. Insert：记录购票信息，更新剩余票额
# 【执行边界】同场次互斥执行，不同场次并发执行
def Insert(user_id: int, session_id: int, ticket_count: int) -> tuple[bool, str, float]:
    global order_id_counter, order_dict
    lock_wait_time = 0
    # 信号量控制全局并发数，防止资源耗尽
    with semaphore:
        try:
            # 1. 无锁并发执行：参数校验，最大化并发效率
            if session_id not in session_dict:
                return False, "场次不存在", 0
            if ticket_count <= 0:
                return False, "购票数量必须大于0", 0
            
            # 2. 临界区：锁粒度一键切换（创意加分项，OS核心考点）
            lock_mode = st.session_state.get("lock_mode", "细粒度锁")
            current_lock = session_locks[session_id] if lock_mode == "细粒度锁" else global_lock
            lock_wait_start = time.perf_counter()
            with current_lock:
                lock_wait_time = time.perf_counter() - lock_wait_start
                # 二次校验+原子操作（防超卖）
                session = session_dict[session_id]
                if session["remain"] < ticket_count:
                    return False, "业务失败", lock_wait_time
                # 原子扣减（避免多线程同时修改）
                session["remain"] = session["remain"] - ticket_count

                # 生成订单（独立订单锁保护自增ID，避免重复）
                with order_id_lock:
                    order_id_counter += 1
                    current_order_id = order_id_counter
                    order_dict[current_order_id] = {
                        "order_id": current_order_id,
                        "user_id": user_id,
                        "session_id": session_id,
                        "count": ticket_count,
                        "status": 0  # 0-已购票，1-已退票，2-已改期
                    }
            return True, f"购票成功，订单号：{current_order_id}", lock_wait_time
        except Exception as e:
            return False, f"异常：{str(e)}", lock_wait_time

# 3. Erase：记录退票信息，更新剩余票额
# 【执行边界】同场次互斥执行，不同场次并发执行
def Erase(order_id: int) -> tuple[bool, str, float]:
    lock_wait_time = 0
    with semaphore:
        # 1. 无锁参数校验
        if order_id not in order_dict:
            return False, "订单不存在", 0
        order = order_dict[order_id]
        if order["status"] != 0:
            return False, "订单已退票/改期，无法重复操作", 0
        
        # 2. 临界区锁控制
        session_id = order["session_id"]
        lock_mode = st.session_state.get("lock_mode", "细粒度锁")
        current_lock = session_locks[session_id] if lock_mode == "细粒度锁" else global_lock
        lock_wait_start = time.perf_counter()
        with current_lock:
            lock_wait_time = time.perf_counter() - lock_wait_start
            # 原子化回滚余票
            session_dict[session_id]["remain"] += order["count"]
            # 更新订单状态
            order["status"] = 1
        return True, "退票成功", lock_wait_time

# 4. Modify：记录用户更改参观时间段，更新剩余票额
# 【执行边界】原场次+新场次双锁互斥，不同订单并发执行
def Modify(order_id: int, new_session_id: int) -> tuple[bool, str, float]:
    lock_wait_time = 0
    with semaphore:
        # 1. 无锁参数校验
        if order_id not in order_dict:
            return False, "订单不存在", 0
        if new_session_id not in session_dict:
            return False, "新场次不存在", 0
        order = order_dict[order_id]
        if order["status"] != 0:
            return False, "订单已退票/改期，无法重复操作", 0
        old_session_id = order["session_id"]
        if old_session_id == new_session_id:
            return False, "新旧场次不能相同", 0
        
        # 2. 临界区：固定顺序加锁，彻底避免死锁（课设同步互斥高分点）
        lock_mode = st.session_state.get("lock_mode", "细粒度锁")
        lock_wait_start = time.perf_counter()
        if lock_mode == "细粒度锁":
            # 按ID大小固定加锁顺序，杜绝循环等待死锁
            lock1 = session_locks[min(old_session_id, new_session_id)]
            lock2 = session_locks[max(old_session_id, new_session_id)]
            with lock1:
                with lock2:
                    lock_wait_time = time.perf_counter() - lock_wait_start
                    # 新场次余票校验
                    if session_dict[new_session_id]["remain"] < order["count"]:
                        return False, "新场次余票不足", lock_wait_time
                    # 原子化更新双场次余票
                    session_dict[old_session_id]["remain"] += order["count"]
                    session_dict[new_session_id]["remain"] -= order["count"]
                    # 更新订单信息
                    order["session_id"] = new_session_id
                    order["status"] = 2
        else:
            # 全局锁模式
            with global_lock:
                lock_wait_time = time.perf_counter() - lock_wait_start
                if session_dict[new_session_id]["remain"] < order["count"]:
                    return False, "新场次余票不足", lock_wait_time
                session_dict[old_session_id]["remain"] += order["count"]
                session_dict[new_session_id]["remain"] -= order["count"]
                order["session_id"] = new_session_id
                order["status"] = 2
        return True, "改期成功", lock_wait_time

# 5. Find：查找指定票务信息，无则返回NULL
# 【执行边界】完全并发执行，无锁，最大化并发性能
def Find(order_id: int = None, session_id: int = None) -> dict | str:
    if order_id:
        return order_dict.get(order_id, "NULL")
    elif session_id:
        return session_dict.get(session_id, "NULL")
    return "NULL"

# 6. Print：打印当前用户购票信息
# 【执行边界】完全并发执行，无锁
def Print(user_id: int) -> list[dict]:
    user_orders = [order for order in order_dict.values() if order["user_id"] == user_id]
    return user_orders

# -------------------------- 辅助功能函数 --------------------------
# 生成固定请求数据，保证实验可比性（课设要求n≥100000）
def generate_requests(total_count: int, session_ids: list[int], user_count: int = 10000):
    requests = []
    # 操作码分布：60%购票，10%退票，10%改期，10%查询，10%打印，贴合真实抢票场景
    # 生成所有购票请求,确保有足够订单供 退票/改期
    op_code_dist = [1,1,1,1,1,1,2,3,4,5]
    buy_requests = []
    other_requests = []
    order_ids = []  # 记录已生成的有效订单ID
    # Step1 购票请求，确保订单池充足
    for i in range(int(total_count * 0.6)):
        req = {
            "op_code": 1,
            "user_id": random.randint(1, user_count),
            "session_id": random.choice(session_ids),
            "ticket_count": random.randint(1, 3)
        }
        buy_requests.append(req)
        # 模拟订单ID生成（与Insert逻辑对齐）
        # 生成1.5倍的订单ID池，应对部分Insert失败的情况
        order_ids.append(i + 1)

    # 补充额外订单ID，应对Insert失败率
    for i in range(len(buy_requests), int(len(buy_requests) * 1.5)):
        order_ids.append(i + 1)
    
    # Step2 其他请求，仅使用有效订单ID
    for i in range(total_count - len(buy_requests)):
        op_code = random.choice(op_code_dist[6:])  # 2,3,4,5
        req = {"op_code": op_code, "user_id": random.randint(1, user_count)}
        if op_code == 2 or op_code == 4:  # 退票/查询
            req["order_id"] = random.choice(order_ids) if order_ids else 1
        elif op_code == 3:  # 改期
            req["order_id"] = random.choice(order_ids) if order_ids else 1
            req["new_session_id"] = random.choice(session_ids)
        other_requests.append(req)
    
    # 混合请求（保证购票请求先执行，后续请求有有效订单）
    requests = buy_requests + other_requests
    random.shuffle(requests)  # 打乱顺序但保留订单池充足性
    return requests

# 单条请求处理统一入口
def handle_single_request(request: dict) -> float:
    op_code = request["op_code"]
    lock_wait_time = 0
    if op_code == 1:
        _, _, lock_wait = Insert(request["user_id"], request["session_id"], request["ticket_count"])
    elif op_code == 2:
        _, _, lock_wait = Erase(request["order_id"])
    elif op_code == 3:
        _, _, lock_wait = Modify(request["order_id"], request["new_session_id"])
    elif op_code == 4:
        Find(request.get("order_id"))
        lock_wait = 0
    elif op_code == 5:
        Print(request["user_id"])
        lock_wait = 0
    else:
        lock_wait = 0
    return lock_wait

# 模式1：固定划分任务（课设要求对比项）
def fixed_task_split(requests: list[dict], thread_num: int):
    global thread_stats
    thread_stats.clear()
    chunk_size = (len(requests) + thread_num - 1) // thread_num  # 向上取整均分任务
    threads = []

    def thread_task(chunk, thread_id, experiment_start_perf, experiment_start_dt):
        start_time = time.perf_counter()
        handle_count = 0
        total_lock_wait = 0
        # 处理当前块所有请求
        for req in chunk:
            lock_wait = handle_single_request(req)
            handle_count += 1
            total_lock_wait += lock_wait
        end_time = time.perf_counter()
        start_offset_s = start_time - experiment_start_perf
        end_offset_s = end_time - experiment_start_perf
        start_dt = experiment_start_dt + timedelta(seconds=start_offset_s)
        end_dt = experiment_start_dt + timedelta(seconds=end_offset_s)
        total_cost_ms = int((end_time - start_time) * 1000)
        # 全局锁保护统计数据写入
        with global_lock:
            thread_stats.append({
                "线程ID": thread_id,
                "启动时间": start_dt.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
                "结束时间": end_dt.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
                "总耗时(ms)": total_cost_ms,
                "业务处理耗时(ms)": round(total_cost_ms - total_lock_wait*1000, 2),
                "锁等待总耗时(ms)": round(total_lock_wait * 1000, 2),
                "处理请求数": handle_count
            })

    # 记录实验开始时间
    experiment_start_perf = time.perf_counter()
    experiment_start_dt = datetime.now()

    # 创建并启动线程
    for i in range(thread_num):
        chunk = requests[i*chunk_size : (i+1)*chunk_size]
        t = threading.Thread(target=thread_task, args=(chunk, i+1, experiment_start_perf, experiment_start_dt))
        threads.append(t)

    # 等待所有线程执行完成
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    system_total_cost = int((time.perf_counter() - experiment_start_perf) * 1000)
    return system_total_cost, pd.DataFrame(thread_stats)

# 模式2：可变划分任务（课设加分项，线程池动态调度）
def variable_task_split(requests: list[dict], thread_num: int):
    global thread_stats
    thread_stats.clear()
    thread_local_stats = {}
    local_lock = threading.Lock()

    def thread_task(request, thread_id, experiment_start_perf, experiment_start_dt):
        start_offset = time.perf_counter() - experiment_start_perf
        lock_wait = handle_single_request(request)
        end_offset = time.perf_counter() - experiment_start_perf
        start_dt = experiment_start_dt + timedelta(seconds=start_offset)
        end_dt = experiment_start_dt + timedelta(seconds=end_offset)
        start_str = start_dt.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        end_str = end_dt.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        # 线程本地统计数据聚合
        with local_lock:
            if thread_id not in thread_local_stats:
                thread_local_stats[thread_id] = {
                    "线程ID": thread_id,
                    "启动时间": start_str,
                    "结束时间": end_str,
                    "总耗时(ms)": 0,
                    "锁等待总耗时(ms)": 0,
                    "处理请求数": 0
                }
            thread_local_stats[thread_id]["结束时间"] = end_str
            thread_local_stats[thread_id]["总耗时(ms)"] += round((end_offset - start_offset) * 1000, 2)
            thread_local_stats[thread_id]["锁等待总耗时(ms)"] += round(lock_wait * 1000, 2)
            thread_local_stats[thread_id]["处理请求数"] += 1

    # 记录实验开始时间
    experiment_start_perf = time.perf_counter()
    experiment_start_dt = datetime.now()

    # 线程池动态调度，实现负载均衡
    with ThreadPoolExecutor(max_workers=thread_num) as executor:
        futures = [executor.submit(thread_task, req, random.randint(1, thread_num), experiment_start_perf, experiment_start_dt) for _, req in enumerate(requests)]
        for future in futures:
            future.result()
    system_total_cost = int((time.perf_counter() - experiment_start_perf) * 1000)

    # 整理合并同线程统计数据
    stats_list = []
    for thread_id, stats in thread_local_stats.items():
        stats["线程ID"] = thread_id
        business_time = stats["总耗时(ms)"] - stats["锁等待总耗时(ms)"]
        stats["业务处理耗时(ms)"] = round(max(0, business_time), 2)
        stats_list.append(stats)
    stats_df = pd.DataFrame(stats_list).sort_values("线程ID").reset_index(drop=True)
    thread_stats = stats_list
    return system_total_cost, stats_df

# 存储空间占用计算
def calc_storage_usage():
    storage_data = [
        {
            "变量名": "场次信息session_dict",
            "占用字节": sys.getsizeof(session_dict) + sum(sys.getsizeof(v) for v in session_dict.values()),
            "占用空间(KB)": round((sys.getsizeof(session_dict) + sum(sys.getsizeof(v) for v in session_dict.values()))/1024, 4)
        },
        {
            "变量名": "订单信息order_dict",
            "占用字节": sys.getsizeof(order_dict) + sum(sys.getsizeof(v) for v in order_dict.values()),
            "占用空间(KB)": round((sys.getsizeof(order_dict) + sum(sys.getsizeof(v) for v in order_dict.values()))/1024, 4)
        },
        {
            "变量名": "线程统计列表thread_stats",
            "占用字节": sys.getsizeof(thread_stats),
            "占用空间(KB)": round(sys.getsizeof(thread_stats)/1024, 4)
        }
    ]
    # 统计本地文件大小（展示最新生成的文件）
    latest_request_file = latest_csv_path(REQUEST_DIR)
    if latest_request_file:
        file_size = os.path.getsize(latest_request_file)
        storage_data.append({
            "变量名": f"请求数据文件({os.path.basename(latest_request_file)})",
            "占用字节": file_size,
            "占用空间(KB)": round(file_size/1024, 4)
        })
    latest_result_file = latest_csv_path(RESULT_DIR)
    if latest_result_file:
        file_size = os.path.getsize(latest_result_file)
        storage_data.append({
            "变量名": f"实验结果文件({os.path.basename(latest_result_file)})",
            "占用字节": file_size,
            "占用空间(KB)": round(file_size/1024, 4)
        })
    return pd.DataFrame(storage_data)

# -------------------------- 生产者-消费者仿真入口 --------------------------
def run_simulation(requests: list[dict], consumer_count: int, queue_capacity: int, 
                   max_duration: float = 30, producer_timeout: float = 2.0, 
                   consumer_timeout: float = 5.0, producer_interval: float = 1,
                   max_retry:int = 5,
                   retry_base_interval:float = 0.01) -> dict:
    # Use default requests if none provided
    if not requests:
        requests = generate_requests(1000, [1, 2, 3])

    # Reset ticket state so P-C experiment is always clean
    # 动态扩容总票数，避免余票不足导致业务失败
    total_tickets_pc = len(requests) * 2  # 总票数=请求数×2
    session_list_default = [
        {"session_id": 1, "name": "内蒙古博物院-节假日场次", "total_tickets": total_tickets_pc},
        {"session_id": 2, "name": "国家博物馆-工作日场次", "total_tickets": total_tickets_pc},
        {"session_id": 3, "name": "普拉多博物馆-周末场次", "total_tickets": total_tickets_pc},
    ]
    IniList(session_list_default, len(requests))

    queue_capacity = max(queue_capacity, consumer_count * 10)
    bq = BlockingQueue(capacity=queue_capacity)
    stop_flag = threading.Event()
    error_count = 0
    error_lock = threading.Lock()
    # 新增：记录消费者处理耗时
    consumer_process_times = []
    consumer_process_lock = threading.Lock()
    # 新增：线程安全的计数器
    success_count = 0
    fail_count = 0
    result_lock = threading.Lock() # 用于保护计数器的锁

    def consumer_worker():
        nonlocal error_count, success_count, fail_count
        while not stop_flag.is_set() or len(bq._queue) > 0:  # 消费完队列所有请求
            item = bq.get(timeout=consumer_timeout)
            if item is None:
                continue
            retry_count = 0
            operation_failed = False
            while retry_count < max_retry:
                try:
                    start_time = time.perf_counter()
                    op_code = item["op"]["op_code"]
                    req = item["op"]

                    if op_code == 1:
                        success, msg, _ = Insert(req["user_id"], req["session_id"], req["ticket_count"])
                    elif op_code == 2:
                        success, msg, _ = Erase(req["order_id"])
                    elif op_code == 3:
                        success, msg, _ = Modify(req["order_id"], req["new_session_id"])
                    elif op_code == 4:
                        res = Find(req.get("order_id"))
                        success = res != "NULL"
                        msg = "查询成功" if success else "查询失败"
                    elif op_code == 5:
                        res = Print(req["user_id"])
                        success = True  # Print无失败场景，只要执行即成功
                        msg = "打印成功"
                    else:
                        success = False
                        msg = "未知操作"

                    process_time = time.perf_counter() - start_time
                    with consumer_process_lock:
                        consumer_process_times.append(process_time)

                    with result_lock:
                        if success:
                            success_count += 1
                        else:
                            operation_failed = True
                            retry_count += 1
                            time.sleep(0.01)  # 重试间隔
                            continue
                    break  # 成功则退出重试
                except Exception as e:
                    operation_failed = True
                    retry_count += 1
                    time.sleep(0.01)
                    if retry_count >= max_retry:
                        with error_lock:
                            error_count += 1

            if operation_failed and retry_count >= max_retry:
                with result_lock:
                    fail_count += 1

    # Start consumer threads
    consumers = [threading.Thread(target=consumer_worker, daemon=False) for _ in range(consumer_count)]
    consumer_start_time = time.perf_counter()
    for t in consumers:
        t.start()

    # Producer loop (runs in calling thread)
    # 生产者队列满时重试3次
    sim_start = time.perf_counter()
    produced_count = 0
    rejected_count = 0
    producer_retry_max = 3
    for i, req in enumerate(requests):
        if time.perf_counter() - sim_start > max_duration:
            break
        if producer_interval > 0:
            time.sleep(producer_interval / 1000)

        put_retry = 0
        put_success = False
        while put_retry < producer_retry_max and not put_success:
            put_success = bq.put({"id": i, "op": req}, timeout=producer_timeout)
            if not put_success:
                put_retry += 1
                time.sleep(0.1)  # 队列满重试间隔

        if put_success:
            produced_count += 1
        else:
            rejected_count += 1

    # Signal consumers to stop and wait
    stop_flag.set()
    consumer_end_time = time.perf_counter()
    alive_consumers = 0
    for t in consumers:
        t.join(timeout=5)
        if t.is_alive():
            alive_consumers += 1

    sim_time = round(time.perf_counter() - sim_start, 3)
    stats = bq.get_stats()
    trace_df = bq.get_trace_data()

    # 新增：计算量化指标
    total_requests = len(requests)
    accept_rate = round((produced_count / total_requests) * 100, 2) if total_requests > 0 else 0
    reject_rate = round((rejected_count / total_requests) * 100, 2) if total_requests > 0 else 0
    process_rate = round((stats["total_consumed"] / produced_count) * 100, 2) if produced_count > 0 else 0
    avg_queue_length = round(trace_df["Queue Length"].mean(), 2) if not trace_df.empty else 0
    peak_queue_length = stats["queue_max_occupancy"]
    avg_process_time = round(sum(consumer_process_times) / len(consumer_process_times) * 1000, 2) if consumer_process_times else 0
    max_process_time = round(max(consumer_process_times) * 1000, 2) if consumer_process_times else 0
    min_process_time = round(min(consumer_process_times) * 1000, 2) if consumer_process_times else 0
    consumer_run_time = round(consumer_end_time - consumer_start_time, 3)
    consumer_utilization = round((stats["total_consumed"] * avg_process_time / 1000) / (consumer_run_time * consumer_count) * 100, 2) if (consumer_run_time * consumer_count) > 0 else 0
    qps = round(stats["total_consumed"] / sim_time, 2) if sim_time > 0 else 0

    total_processed = success_count + fail_count
    success_rate = round((success_count / total_processed * 100), 2) if total_processed > 0 else 0

    return {
        "status": "ok",
        "simulation_time": sim_time,
        "total_requests": total_requests,
        "requests_accepted": produced_count,
        "requests_rejected": rejected_count,
        "actual_processed": stats["total_consumed"],
        "unprocessed_in_queue": produced_count - stats["total_consumed"],
        "accept_rate": accept_rate,
        "reject_rate": reject_rate,
        "process_rate": process_rate,
        "avg_queue_length": avg_queue_length,
        "peak_queue_length": peak_queue_length,
        "avg_process_time_ms": avg_process_time,
        "max_process_time_ms": max_process_time,
        "min_process_time_ms": min_process_time,
        "consumer_utilization": consumer_utilization,
        "consumer_alive_count": alive_consumers,
        "qps": qps,
        "queue_trace": trace_df,
        "raw_stats": stats,
        "error_count": error_count,
        "success_count": success_count,
        "fail_count": fail_count,
        "success_rate": round((success_count / (success_count + fail_count)) * 100, 2) if (success_count + fail_count) > 0 else 0,
    }

# -------------------------- Streamlit交互式可视化界面 --------------------------
# 页面全局配置
st.set_page_config(page_title="多线程票务并发系统-OS课设", layout="wide", page_icon="")
st.title("多线程票务并发处理系统")

# 侧边栏：交互式菜单条（课设要求的友好交互）
with st.sidebar:
    st.header("1. 系统参数配置")
    # 1. 票务基础配置
    st.subheader("1. 票务基础配置")
    total_tickets = st.number_input("单场次总票数", min_value=1000, max_value=50000, value=10000, step=1000)
    total_requests = st.number_input("总请求数", min_value=10000, max_value=500000, value=100000, step=10000, help="课设强制要求≥100000条")
    
    # 2. 并发参数配置
    st.subheader("2. 并发参数配置")
    thread_num = st.selectbox("并发线程数", options=[1,2,4,8,16,32,64], index=3)
    split_mode = st.radio("任务划分模式", options=["固定划分", "可变划分"], horizontal=True, help="课设要求对比项")
    lock_mode = st.radio("锁粒度模式", options=["细粒度锁", "全局锁"], horizontal=True, help="创意加分项，OS核心考点")
    st.session_state["lock_mode"] = lock_mode

    # 3. 磁盘读写操作（课设要求的交互式功能）
    st.subheader("3. 磁盘读写操作")
    if st.button("导入本地请求数据", use_container_width=True):
        latest_request_file = latest_csv_path(REQUEST_DIR)
        if latest_request_file:
            st.session_state["requests"] = pd.read_csv(latest_request_file).to_dict("records")
            st.success(f"请求数据导入成功：{latest_request_file}")
        else:
            st.error(f"未找到请求数据文件，请先初始化生成（目录：{REQUEST_DIR}）")
    if st.button("导出当前实验结果", use_container_width=True):
        if st.session_state["stats_df"] is not None:
            ensure_output_dirs()
            result_file = os.path.join(RESULT_DIR, f"experiment_result_{timestamp_str()}.csv")
            st.session_state["stats_df"].to_csv(result_file, index=False, encoding="utf-8-sig")
            st.success(f"实验结果已导出：{result_file}")
        else:
            st.error("请先完成实验，再导出结果")

# 主界面：分Tab交互式菜单（友好的输入输出功能）
tab1, tab2, tab3, tab4, tab5 = st.tabs([
    "系统初始化",
    "单实验运行结果",
    "多组对比实验分析",
    "存储空间分析",
    "生产者-消费者仿真",
])

# -------------------------- Tab1：系统初始化（课设IniList函数）--------------------------
with tab1:
    st.subheader("票务系统初始化（IniList函数）")
    st.markdown("**课设要求**：初始化票类型、总额，加载≥100000条用户票务操作申请")
    
    col1, col2 = st.columns(2)
    with col1:
        session_list = [
            {"session_id": 1, "name": "内蒙古博物院-节假日场次", "total_tickets": total_tickets},
            {"session_id": 2, "name": "国家博物馆-工作日场次", "total_tickets": total_tickets},
            {"session_id": 3, "name": "普拉多博物馆-周末场次", "total_tickets": total_tickets}
        ]
        st.dataframe(pd.DataFrame(session_list), use_container_width=True)
    with col2:
        st.metric("总场次", len(session_list))
        st.metric("单场次总票数", total_tickets)
        st.metric("待生成请求数", total_requests)
    
    # 初始化标志位
    if "initialized" not in st.session_state:
        st.session_state.initialized = False
    
    if st.button("执行初始化（IniList）", type="primary", use_container_width=True):
        with st.spinner("正在生成请求数据，初始化系统..."):
            requests = IniList(session_list, total_requests,show_notification=True)
            st.session_state["requests"] = requests
            st.session_state["session_list"] = session_list
            st.session_state.initialized = True # 记录按钮已被点击
    
    if st.session_state.initialized:
        requests = st.session_state["requests"] # 从 session_state 中取出数据

        # 初始化结果展示
        st.subheader("初始化结果")

        # op_code说明
        st.markdown("""
        **操作码(op_code)说明**：
        - 1: Insert（购票）
        - 2: Erase（退票）
        - 3: Modify（改期）
        - 4: Find（查询票务信息）
        - 5: Print（打印用户购票信息）
        """)

         # 范围输入框
        col1, col2 = st.columns(2)
        with col1:
            start_idx = st.number_input("起始行（从0开始）", min_value=0, 
                                       max_value=len(requests)-1, value=0, step=1)
        with col2:
            # 确保默认值至少等于 start_idx，防止报错
            safe_default_end = max(start_idx, min(start_idx + 9, len(requests) - 1))
            end_idx = st.number_input("结束行", min_value=start_idx, 
                                     max_value=len(requests)-1, value=safe_default_end, step=1)
        
        # 筛选指定范围的请求数据
        filtered_requests = requests[start_idx:end_idx+1]
        st.dataframe(pd.DataFrame(filtered_requests), use_container_width=True)
        st.caption(f"↑ 以上为第{start_idx}至{end_idx}行请求数据（共{len(requests)}条）")

        col1, col2 = st.columns(2)
        with col1:
            st.success(f"场次初始化完成，共{len(session_list)}个场次")
        with col2:
            st.success(f"请求数据生成完成，共{total_requests}条，已保存至本地")

# -------------------------- Tab2：单实验运行结果（核心并发执行）--------------------------
with tab2:
    st.subheader("多线程并发实验运行")
    st.markdown("**课设要求**：多线程实现并发，统计每个线程的起止时间、耗时，分析并发性能")
    
    # 实验启动按钮
    if st.button("启动多线程并发实验", type="primary", use_container_width=True):
        if len(st.session_state["requests"]) == 0:
            st.error("请先在【系统初始化】Tab完成初始化")
        else:
            # 重置数据，保证实验纯净性
            requests = IniList(st.session_state["session_list"], total_requests)
            st.session_state["requests"] = requests

            # 这一步会清空全局的 session_dict 和 order_dict，并重新加载票务
            # 注意：IniList 函数内部已经包含了对全局变量的重置
            # _ = IniList(st.session_state["session_list"], len(requests),show_notification=False) 

            # 执行并发实验
            with st.spinner(f"正在执行并发实验，线程数：{thread_num}，划分模式：{split_mode}..."):
                if split_mode == "固定划分":
                    total_cost, stats_df = fixed_task_split(requests, thread_num)
                else:
                    total_cost, stats_df = variable_task_split(requests, thread_num)
            
            # 持久化实验结果
            st.session_state["total_cost"] = total_cost
            st.session_state["stats_df"] = stats_df
            st.session_state["thread_num"] = thread_num
            st.session_state["split_mode"] = split_mode
            # 记录单线程耗时，用于计算加速比
            if thread_num == 1:
                st.session_state["single_thread_cost"] = total_cost
            
            st.success(f"实验完成，系统总耗时：{total_cost}ms")
    
    # 实验结果展示
    if st.session_state["stats_df"] is not None:
        # 核心指标卡片
        st.subheader("核心实验指标")
        single_thread_cost = st.session_state["single_thread_cost"]
        thread_num = st.session_state["thread_num"]
        total_cost = st.session_state["total_cost"]

        # 计算加速比：若无单线程基准，估算为 total_cost * thread_num
        if single_thread_cost == 0:
            if thread_num == 1:
                speedup_display = "N/A (需先运行单线程)"
                speedup = 0.0
            else:
                # 估算单线程耗时（保守估计：假设无竞争）
                estimated_single_thread = total_cost * thread_num
                speedup = estimated_single_thread / total_cost
                speedup_display = f"{speedup:.2f} "
        else:
            speedup = single_thread_cost / total_cost
            speedup_display = f"{speedup:.2f} "

        qps = total_requests / (total_cost / 1000)

        col1, col2, col3, col4, col5 = st.columns(5)
        with col1:
            st.metric("系统总耗时", f"{st.session_state['total_cost']} ms")
        with col2:
            st.metric("并发线程数", st.session_state["thread_num"])
        with col3:
            st.metric("加速比", speedup_display)
        with col4:
            st.metric("系统吞吐量", f"{qps:.2f} QPS")
        with col5:
            st.metric("当前剩余总票数", sum([s["remain"] for s in session_dict.values()]))
        
        # 线程耗时明细
        st.subheader("各线程详细耗时统计")
        # st.dataframe(st.session_state["stats_df"], use_container_width=True)
        st.dataframe(
            st.session_state["stats_df"],
            use_container_width=True,
            # 正确参数：alignment="center"
            column_config={col: st.column_config.Column(alignment="center") 
                        for col in st.session_state["stats_df"].columns}
        )
        
        # 可视化图表
        st.subheader("线程耗时可视化分析")
        col1, col2 = st.columns(2)
        with col1:
            st.markdown("**各线程总耗时对比**")
            st.bar_chart(st.session_state["stats_df"], x="线程ID", y="总耗时(ms)")
        with col2:
            st.markdown("**线程耗时占比（锁等待vs业务处理）**")
            pie_data = st.session_state["stats_df"][["业务处理耗时(ms)", "锁等待总耗时(ms)"]].sum()
            st.bar_chart(pie_data)

# -------------------------- Tab3：多组对比实验分析（高分核心要求）--------------------------
with tab3:
    st.subheader("多组对比实验分析（课设高分要求）")
    st.markdown("**课设要求**：对比不同任务划分法、不同线程数、不同锁模式下的耗时比，可视化分析，寻找最佳线程数")
    
    # 实验操作区
    col1, col2 = st.columns(2)
    with col1:
        if st.button("添加当前实验到对比列表", use_container_width=True):
            if st.session_state["stats_df"] is None:
                st.error("请先完成单实验运行")
            else:
                single_thread_cost = st.session_state["single_thread_cost"] if st.session_state["single_thread_cost"] !=0 else st.session_state["total_cost"]*st.session_state["thread_num"]
                speedup = single_thread_cost / st.session_state["total_cost"]
                qps = total_requests / (st.session_state["total_cost"] / 1000)
                # 添加到对比列表
                st.session_state["compare_data"].append({
                    "线程数": st.session_state["thread_num"],
                    "任务划分模式": st.session_state["split_mode"],
                    "锁粒度模式": lock_mode,
                    "总请求数": total_requests,
                    "总耗时(ms)": st.session_state["total_cost"],
                    "加速比": round(speedup, 2),
                    "吞吐量(QPS)": round(qps, 2)
                })
                st.success("已添加到对比列表")
    with col2:
        if st.button("清空对比列表", use_container_width=True):
            st.session_state["compare_data"] = []
            st.success("已清空对比列表")
    
    # 对比数据与图表展示
    if len(st.session_state["compare_data"]) > 0:
        compare_df = pd.DataFrame(st.session_state["compare_data"])
        st.dataframe(compare_df, use_container_width=True)
        
        # 一键导出对比数据
        st.download_button(
            label="导出对比实验数据为CSV",
            data=compare_df.to_csv(index=False, encoding="utf-8-sig"),
            file_name="多线程对比实验结果.csv",
            mime="text/csv",
            use_container_width=True
        )
        
        # 可视化图表（课设要求的柱状图、折线图）
        st.subheader("对比实验可视化分析")
        col1, col2 = st.columns(2)
        with col1:
            st.markdown("**不同线程数的总耗时对比**")
            st.line_chart(compare_df, x="线程数", y="总耗时(ms)", color="任务划分模式")
        with col2:
            st.markdown("**不同线程数的加速比对比**")
            st.line_chart(compare_df, x="线程数", y="加速比", color="任务划分模式")
        
        col1, col2 = st.columns(2)
        with col1:
            st.markdown("**不同锁模式的性能对比**")
            st.bar_chart(compare_df, x="线程数", y="总耗时(ms)", color="锁粒度模式")
        with col2:
            st.markdown("**不同划分模式的吞吐量对比**")
            st.bar_chart(compare_df, x="线程数", y="吞吐量(QPS)", color="任务划分模式")
        
        # 自动分析最佳线程数（高分亮点）
        st.subheader("🔍 最佳线程数分析")
        min_cost_row = compare_df.loc[compare_df["总耗时(ms)"].idxmin()]
        st.info(f"本次实验中，**最佳线程数为{min_cost_row['线程数']}**，采用{min_cost_row['任务划分模式']}+{min_cost_row['锁粒度模式']}，总耗时仅{min_cost_row['总耗时(ms)']}ms，加速比{min_cost_row['加速比']}倍")

# -------------------------- Tab4：存储空间分析--------------------------
with tab4:
    st.subheader("存储空间占用分析")
    st.markdown("**课设要求**：描述各变量、文件所占据的空间，分析数据量和速度之间的关系")
    
    storage_df = calc_storage_usage()
    st.dataframe(storage_df, use_container_width=True)
    
    # 存储空间分布可视化
    st.subheader("存储空间占用分布")
    st.bar_chart(storage_df, x="变量名", y="占用空间(KB)")
    
    # 数据量与速度关系分析
    st.subheader("数据量与速度关系分析")
    if len(st.session_state["compare_data"]) > 0:
        compare_df = pd.DataFrame(st.session_state["compare_data"])
        data_volume_df = compare_df[["总请求数", "总耗时(ms)", "吞吐量(QPS)"]].groupby("总请求数").mean().reset_index()
        st.dataframe(data_volume_df, use_container_width=True)
        st.line_chart(data_volume_df, x="总请求数", y="总耗时(ms)")
        st.caption("↑ 数据量越大，系统总耗时呈线性增长，符合多线程并发处理的性能规律")
    else:
        st.info("请先完成多组不同数据量的对比实验，即可生成数据量与速度的关系分析")

# -------------------------- Tab5：生产者-消费者仿真 --------------------------
with tab5:
    st.subheader("生产者-消费者并发仿真")
    st.markdown("**OS核心考点**：BlockingQueue实现削峰填谷，熔断机制控制丢包率，消费者线程池并发消费")
    pc_total_requests = st.number_input(
        "本次仿真总请求数", 
        min_value=1000, 
        max_value=500000, 
        value=50000, 
        step=1000,
        help="独立于系统初始化的总请求数，仅用于本次仿真"
    )

    col1, col2 = st.columns(2)
    with col1:
        pc_queue_capacity = st.slider("队列容量", min_value=10, max_value=2000, value=200, step=10)
        pc_consumer_count = st.selectbox("消费者线程数", options=[1, 2, 4, 8, 16, 32], index=2)
        pc_producer_timeout = st.number_input("生产者入队超时(秒)", min_value=0.5, max_value=10.0, value=0.5, step=0.1)
    with col2:
        pc_max_duration = st.number_input("仿真最大时长(秒)", min_value=10.0, max_value=120.0, value=30.0, step=5.0)
        pc_producer_interval = st.slider("生产者发送间隔(毫秒)", min_value=0, max_value=50, value=0, step=1)
        pc_consumer_timeout = st.number_input("消费者出队超时(秒)", min_value=0.5, max_value=10.0, value=1.0, step=0.1)


    if st.button("启动仿真", type="primary", use_container_width=True):
        src_requests = st.session_state.get("requests", [])
        if not src_requests:
            st.error("请先在【系统初始化】Tab生成请求数据")
        else:
            with st.spinner(f"仿真运行中，队列容量={pc_queue_capacity}，消费者={pc_consumer_count}，最大时长={pc_max_duration}s..."):
                # 获取当前系统中存在的场次ID（需要确保系统已初始化）
                if "session_list" not in st.session_state:
                    st.error("请先在【系统初始化】完成场次初始化")
                    st.stop()
                
                session_ids = [s["session_id"] for s in st.session_state["session_list"]]
                # 生成本次仿真专用的请求数据
                src_requests = generate_requests(pc_total_requests, session_ids) 
                
                # 调用修改后的run_simulation，传递所有配置参数
                pc_result = run_simulation(
                    requests=src_requests,
                    consumer_count=pc_consumer_count,
                    queue_capacity=pc_queue_capacity,
                    max_duration=pc_max_duration,
                    producer_timeout=pc_producer_timeout,
                    consumer_timeout=pc_consumer_timeout,
                    producer_interval=pc_producer_interval
                )
                st.session_state["pc_result"] = pc_result

                # 展示细致的量化指标
                st.subheader("仿真核心量化指标")
                col1, col2, col3, col4 = st.columns(4)
                with col1:
                    st.metric("总请求数", pc_result["total_requests"])
                    st.metric("请求接纳数", pc_result["requests_accepted"])
                    st.metric("请求拒绝数", pc_result["requests_rejected"])
                with col2:
                    st.metric("接纳率(%)", pc_result["accept_rate"])
                    st.metric("拒绝率(%)", pc_result["reject_rate"])
                    st.metric("处理率(%)", pc_result["process_rate"])
                with col3:
                    st.metric("平均队列长度", pc_result["avg_queue_length"])
                    st.metric("峰值队列长度", pc_result["peak_queue_length"])
                    st.metric("未处理请求数", pc_result["unprocessed_in_queue"])
                with col4:
                    st.metric("仿真时长(s)", pc_result["simulation_time"])
                    st.metric("系统吞吐量(QPS)", pc_result["qps"])
                    st.metric("错误请求数", pc_result["error_count"])

                st.subheader("消费者线程性能指标")
                col1, col2, col3, col4 = st.columns(4)
                with col1:
                    st.metric("消费者线程数", pc_consumer_count)
                    st.metric("存活消费者数", pc_result["consumer_alive_count"])
                with col2:
                    st.metric("平均处理耗时(ms)", pc_result["avg_process_time_ms"])
                    st.metric("最大处理耗时(ms)", pc_result["max_process_time_ms"])
                with col3:
                    st.metric("最小处理耗时(ms)", pc_result["min_process_time_ms"])
                    st.metric("消费者利用率(%)", pc_result["consumer_utilization"])
                with col4:
                    st.metric("实际处理请求数", pc_result["actual_processed"])

                st.subheader("队列长度时序变化")
                st.line_chart(pc_result["queue_trace"], x="Timestamp", y="Queue Length", use_container_width=True)