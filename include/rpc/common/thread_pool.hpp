#pragma once

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <queue>
#include <thread>
#include <utility>
#include <vector>

namespace rpc
{
    class ThreadPool
    {
    public:
        using ptr = std::shared_ptr<ThreadPool>;
        using Task = std::function<void()>;

        static constexpr size_t kDefaultMaxQueueSize = 10000;

        explicit ThreadPool(size_t num_threads, size_t max_queue_size = kDefaultMaxQueueSize)
            : _max_queue_size(max_queue_size), _stopping(false)
        {
            if (num_threads == 0)
            {
                num_threads = 1;
            }
            _workers.reserve(num_threads);
            for (size_t i = 0; i < num_threads; ++i)
            {
                _workers.emplace_back(&ThreadPool::workerLoop, this);
            }
        }

        ~ThreadPool()
        {
            stop();
        }

        ThreadPool(const ThreadPool &) = delete;
        ThreadPool &operator=(const ThreadPool &) = delete;

        bool enqueue(Task task)
        {
            {
                std::unique_lock<std::mutex> lock(_mutex);
                if (_stopping)
                {
                    return false;
                }
                if (_max_queue_size > 0 && _tasks.size() >= _max_queue_size)
                {
                    return false;
                }
                _tasks.push(std::move(task));
            }
            _cv.notify_one();
            return true;
        }

        void stop()
        {
            {
                std::unique_lock<std::mutex> lock(_mutex);
                if (_stopping)
                {
                    return;
                }
                _stopping = true;
            }
            _cv.notify_all();
            for (auto &worker : _workers)
            {
                if (worker.joinable())
                {
                    worker.join();
                }
            }
            _workers.clear();
        }

        size_t threadCount() const
        {
            return _workers.size();
        }

    private:
        void workerLoop()
        {
            while (true)
            {
                Task task;
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    _cv.wait(lock, [this]() { return _stopping || !_tasks.empty(); });
                    if (_stopping && _tasks.empty())
                    {
                        return;
                    }
                    task = std::move(_tasks.front());
                    _tasks.pop();
                }
                if (task)
                {
                    try
                    {
                        task();
                    }
                    catch (...)
                    {
                        // Isolate unexpected exceptions from terminating worker threads.
                    }
                }
            }
        }

    private:
        std::mutex _mutex;
        std::condition_variable _cv;
        std::queue<Task> _tasks;
        std::vector<std::thread> _workers;
        size_t _max_queue_size;
        bool _stopping;
    };
} // namespace rpc
