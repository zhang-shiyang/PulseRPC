#pragma once

#include <chrono>
#include <cstddef>
#include <mutex>
#include <string>
#include <unordered_map>

namespace rpc
{
    namespace client
    {
        enum class CircuitState
        {
            CLOSED = 0,
            OPEN,
            HALF_OPEN
        };

        struct CircuitBreakerConfig
        {
            bool enabled = true;
            size_t failure_threshold = 5;           // Consecutive failures to trip CLOSED -> OPEN
            int open_timeout_ms = 5000;             // Cooldown before OPEN -> HALF_OPEN
            size_t half_open_max_probes = 1;        // Max concurrent probe calls in HALF_OPEN
            size_t half_open_success_threshold = 2; // Consecutive probe successes for HALF_OPEN -> CLOSED
        };

        class CircuitBreakerRegistry
        {
        public:
            using Clock = std::chrono::steady_clock;

            explicit CircuitBreakerRegistry(const CircuitBreakerConfig &cfg = CircuitBreakerConfig())
                : _cfg(cfg) {}

            void setConfig(const CircuitBreakerConfig &cfg)
            {
                std::lock_guard<std::mutex> lock(_mutex);
                _cfg = cfg;
            }

            CircuitBreakerConfig config() const
            {
                std::lock_guard<std::mutex> lock(_mutex);
                return _cfg;
            }

            bool allowRequest(const std::string &node_key)
            {
                std::lock_guard<std::mutex> lock(_mutex);
                if (!_cfg.enabled)
                {
                    return true;
                }
                NodeCircuit &node = _nodes[node_key];
                if (node.state == CircuitState::CLOSED)
                {
                    return true;
                }
                if (node.state == CircuitState::OPEN)
                {
                    auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                                          Clock::now() - node.opened_at)
                                          .count();
                    if (elapsed_ms >= _cfg.open_timeout_ms)
                    {
                        node.state = CircuitState::HALF_OPEN;
                        node.half_open_in_flight = 1;
                        node.half_open_successes = 0;
                        return true;
                    }
                    return false;
                }
                // HALF_OPEN: allow bounded probes to prevent thundering herd
                if (node.half_open_in_flight < _cfg.half_open_max_probes)
                {
                    ++node.half_open_in_flight;
                    return true;
                }
                return false;
            }

            void recordSuccess(const std::string &node_key)
            {
                std::lock_guard<std::mutex> lock(_mutex);
                if (!_cfg.enabled)
                {
                    return;
                }
                auto it = _nodes.find(node_key);
                if (it == _nodes.end())
                {
                    return;
                }
                NodeCircuit &node = it->second;
                if (node.state == CircuitState::CLOSED)
                {
                    node.consecutive_failures = 0;
                }
                else if (node.state == CircuitState::HALF_OPEN)
                {
                    if (node.half_open_in_flight > 0)
                    {
                        --node.half_open_in_flight;
                    }
                    ++node.half_open_successes;
                    if (node.half_open_successes >= _cfg.half_open_success_threshold)
                    {
                        node.state = CircuitState::CLOSED;
                        node.consecutive_failures = 0;
                        node.half_open_in_flight = 0;
                        node.half_open_successes = 0;
                    }
                }
            }

            void recordFailure(const std::string &node_key)
            {
                std::lock_guard<std::mutex> lock(_mutex);
                if (!_cfg.enabled)
                {
                    return;
                }
                NodeCircuit &node = _nodes[node_key];
                if (node.state == CircuitState::CLOSED)
                {
                    ++node.consecutive_failures;
                    if (node.consecutive_failures >= _cfg.failure_threshold)
                    {
                        node.state = CircuitState::OPEN;
                        node.opened_at = Clock::now();
                        node.half_open_in_flight = 0;
                        node.half_open_successes = 0;
                    }
                }
                else if (node.state == CircuitState::HALF_OPEN)
                {
                    // Probe failed: immediately trip back to OPEN
                    node.state = CircuitState::OPEN;
                    node.opened_at = Clock::now();
                    node.half_open_in_flight = 0;
                    node.half_open_successes = 0;
                }
            }

            CircuitState state(const std::string &node_key) const
            {
                std::lock_guard<std::mutex> lock(_mutex);
                auto it = _nodes.find(node_key);
                if (it == _nodes.end())
                {
                    return CircuitState::CLOSED;
                }
                return it->second.state;
            }

            void reset(const std::string &node_key)
            {
                std::lock_guard<std::mutex> lock(_mutex);
                _nodes.erase(node_key);
            }

        private:
            struct NodeCircuit
            {
                CircuitState state = CircuitState::CLOSED;
                size_t consecutive_failures = 0;
                size_t half_open_in_flight = 0;
                size_t half_open_successes = 0;
                Clock::time_point opened_at;
            };

            mutable std::mutex _mutex;
            CircuitBreakerConfig _cfg;
            std::unordered_map<std::string, NodeCircuit> _nodes;
        };
    } // namespace client
} // namespace rpc
