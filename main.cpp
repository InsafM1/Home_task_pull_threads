#include <atomic>
#include <chrono>
#include <iostream>
#include <numeric>
#include <thread>
#include <vector>
#include <mutex>
#include <functional>
#include <condition_variable>
#include <queue>

struct task_t {
  void operator()();
};

struct th_pool_t {
  using f_t = std::function< void(void) >;
  explicit th_pool_t(unsigned int k);
  ~th_pool_t();
  void submit(f_t f);

  void pause();
  void resume();

  void wait();

  void submit_batch(std::vector<f_t> tasks);
private:
  void execute();
  std::queue< f_t > tasks_;
  std::mutex mx_;
  std::condition_variable cd_;
  std::condition_variable cv_wait_;
  bool stop_{false};
  bool paused_{false};
  size_t active_tasks_{0};
  std::vector< std::thread > ths_;
};

void th_pool_t::submit(f_t f) {
  mx_.lock();
  tasks_.push(std::move(f));
  mx_.unlock();
  cd_.notify_one();
}

th_pool_t::th_pool_t(unsigned int k) {
  auto thf = [this]() { execute(); };
  for (; k; --k) {
    ths_.emplace_back(thf);
  }
}

th_pool_t::~th_pool_t() {
  mx_.lock();
  stop_ = true;
  mx_.unlock();
  cd_.notify_all();
  for (auto && th: ths_) {
    th.join();
  }
}

void th_pool_t::execute() {
  std::unique_lock lck(mx_);
  do {
    auto proceed = [&]() {
      return (!tasks_.empty() && !paused_) || stop_;
    };
    cd_.wait(lck, proceed);

    if (stop_ || paused_) {
      continue;
    }

    if (tasks_.empty()) {
      continue;
    }

    auto task = std::move(tasks_.front());
    tasks_.pop();
    active_tasks_++;
    lck.unlock();

    try {
      task();
    } catch (...) {

    }

    lck.lock();
    active_tasks_--;

    if (tasks_.empty() && active_tasks_ == 0) {
      cv_wait_.notify_all();
    }
  } while (!stop_ || !tasks_.empty());
}

void th_pool_t::pause() {
  std::unique_lock<std::mutex> lock(mx_);
  paused_ = true;
}

void th_pool_t::resume() {
  {
    std::unique_lock<std::mutex> lock(mx_);
    paused_ = false;
  }
  cd_.notify_all();
}

void th_pool_t::wait() {
  std::unique_lock<std::mutex> lock(mx_);
  auto noTasks = [this]() {
    return tasks_.empty() && active_tasks_ == 0;
  };
  cv_wait_.wait(lock, noTasks);
}

void th_pool_t::submit_batch(std::vector<f_t> tasks) {
  if (tasks.empty()) {
    return;
  }

  {
    std::lock_guard<std::mutex> lk(mx_);
    for (auto& t : tasks) {
      tasks_.push(std::move(t));
    }
  }
  cd_.notify_all();
}

int main() {
  th_pool_t pool(4);

  std::vector<th_pool_t::f_t> batch;
  for (int i = 0; i < 100; ++i) {
    batch.push_back([i] { std::this_thread::sleep_for(std::chrono::milliseconds(10)); });
  }
  pool.submit_batch(std::move(batch));
  pool.wait();
}
