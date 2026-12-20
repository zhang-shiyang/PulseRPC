#pragma once

#include <algorithm>
#include <atomic>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <random>
#include <string>
#include <unordered_map>
#include <vector>

#include "rpc/client/call_manager.hpp"
#include "rpc/common/logger.hpp"
#include "rpc/common/utils.hpp"
#include "rpc/protocol/message.hpp"

namespace rpc
{
    namespace client
    {
        enum class LoadBalanceStrategy
        {
            ROUND_ROBIN = 0,
            RANDOM,
            CONSISTENT_HASH
        };

        class LoadBalancer
        {
        public:
            using ptr = std::shared_ptr<LoadBalancer>;
            virtual ~LoadBalancer() = default;
            virtual bool select(const std::vector<Address> &hosts, const std::string &key, Address &selected) = 0;
        };

        class RoundRobinLoadBalancer : public LoadBalancer
        {
        public:
            bool select(const std::vector<Address> &hosts, const std::string &key, Address &selected) override
            {
                (void)key;
                if (hosts.empty())
                {
                    return false;
                }
                size_t pos = _idx.fetch_add(1, std::memory_order_relaxed) % hosts.size();
                selected = hosts[pos];
                return true;
            }

        private:
            std::atomic<size_t> _idx{0};
        };

        class RandomLoadBalancer : public LoadBalancer
        {
        public:
            bool select(const std::vector<Address> &hosts, const std::string &key, Address &selected) override
            {
                (void)key;
                if (hosts.empty())
                {
                    return false;
                }
                thread_local std::mt19937 gen(std::random_device{}());
                std::uniform_int_distribution<size_t> dist(0, hosts.size() - 1);
                selected = hosts[dist(gen)];
                return true;
            }
        };

        class ConsistentHashLoadBalancer : public LoadBalancer
        {
        public:
            explicit ConsistentHashLoadBalancer(size_t virtual_nodes = 64) : _virtual_nodes(virtual_nodes) {}

            bool select(const std::vector<Address> &hosts, const std::string &key, Address &selected) override
            {
                if (hosts.empty())
                {
                    return false;
                }
                std::map<size_t, Address> ring;
                std::hash<std::string> hasher;
                for (const auto &host : hosts)
                {
                    std::string base = host.first + ":" + std::to_string(host.second);
                    for (size_t v = 0; v < _virtual_nodes; ++v)
                    {
                        size_t h = hasher(base + "#" + std::to_string(v));
                        ring[h] = host;
                    }
                }
                size_t target = hasher(key);
                auto it = ring.lower_bound(target);
                if (it == ring.end())
                {
                    it = ring.begin();
                }
                selected = it->second;
                return true;
            }

        private:
            size_t _virtual_nodes;
        };

        inline LoadBalancer::ptr createLoadBalancer(LoadBalanceStrategy strategy)
        {
            switch (strategy)
            {
            case LoadBalanceStrategy::RANDOM:
                return std::make_shared<RandomLoadBalancer>();
            case LoadBalanceStrategy::CONSISTENT_HASH:
                return std::make_shared<ConsistentHashLoadBalancer>();
            case LoadBalanceStrategy::ROUND_ROBIN:
            default:
                return std::make_shared<RoundRobinLoadBalancer>();
            }
        }

        class ServiceRegistrar
        {
        public:
            using ptr = std::shared_ptr<ServiceRegistrar>;

            explicit ServiceRegistrar(const CallManager::ptr &call_manager) : _call_manager(call_manager) {}

            bool registerMethod(const BaseConnection::ptr &conn, const std::string &method, const Address &host)
            {
                auto msg_req = MessageFactory::create<ServiceRequest>();
                msg_req->setId(UuidGenerator::next());
                msg_req->setMType(MType::REQ_SERVICE);
                msg_req->setMethod(method);
                msg_req->setHost(host);
                msg_req->setOptype(ServiceOptype::SERVICE_REGISTRY);

                BaseMessage::ptr msg_rsp;
                if (!_call_manager->send(conn, msg_req, msg_rsp))
                {
                    ELOG("Failed to register method: %s", method.c_str());
                    return false;
                }
                auto service_rsp = std::dynamic_pointer_cast<ServiceResponse>(msg_rsp);
                if (!service_rsp)
                {
                    ELOG("Failed to cast register response to ServiceResponse!");
                    return false;
                }
                if (service_rsp->rcode() != RCode::RCODE_OK)
                {
                    ELOG("Register method '%s' rejected: %s", method.c_str(), errReason(service_rsp->rcode()).c_str());
                    return false;
                }
                return true;
            }

        private:
            CallManager::ptr _call_manager;
        };

        class HostPool
        {
        public:
            using ptr = std::shared_ptr<HostPool>;

            explicit HostPool(LoadBalanceStrategy strategy = LoadBalanceStrategy::ROUND_ROBIN)
                : _balancer(createLoadBalancer(strategy)) {}

            HostPool(const std::vector<Address> &hosts, LoadBalanceStrategy strategy = LoadBalanceStrategy::ROUND_ROBIN)
                : _balancer(createLoadBalancer(strategy)), _hosts(hosts) {}

            void setStrategy(LoadBalanceStrategy strategy)
            {
                std::unique_lock<std::mutex> lock(_mutex);
                _balancer = createLoadBalancer(strategy);
            }

            void appendHost(const Address &host)
            {
                std::unique_lock<std::mutex> lock(_mutex);
                if (std::find(_hosts.begin(), _hosts.end(), host) == _hosts.end())
                {
                    _hosts.push_back(host);
                }
            }

            void removeHost(const Address &host)
            {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = std::find(_hosts.begin(), _hosts.end(), host);
                if (it != _hosts.end())
                {
                    _hosts.erase(it);
                }
            }

            bool chooseHost(Address &host, const std::string &key = "")
            {
                std::unique_lock<std::mutex> lock(_mutex);
                return _balancer->select(_hosts, key, host);
            }

            bool empty()
            {
                std::unique_lock<std::mutex> lock(_mutex);
                return _hosts.empty();
            }

        private:
            std::mutex _mutex;
            LoadBalancer::ptr _balancer;
            std::vector<Address> _hosts;
        };

        class ServiceDiscovery
        {
        public:
            using ptr = std::shared_ptr<ServiceDiscovery>;
            using OfflineCallback = std::function<void(const Address &)>;

            ServiceDiscovery(const CallManager::ptr &call_manager, const OfflineCallback &cb,
                             LoadBalanceStrategy strategy = LoadBalanceStrategy::ROUND_ROBIN)
                : _offline_callback(cb), _strategy(strategy), _call_manager(call_manager) {}

            void setLoadBalanceStrategy(LoadBalanceStrategy strategy)
            {
                std::unique_lock<std::mutex> lock(_mutex);
                _strategy = strategy;
                for (auto &kv : _method_hosts)
                {
                    kv.second->setStrategy(strategy);
                }
            }

            bool discover(const BaseConnection::ptr &conn, const std::string &method,
                          Address &host, const std::string &hash_key = "")
            {
                const std::string &lb_key = hash_key.empty() ? method : hash_key;
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    auto it = _method_hosts.find(method);
                    if (it != _method_hosts.end() && it->second->chooseHost(host, lb_key))
                    {
                        return true;
                    }
                }

                // Serialize cold-start discovery RPCs to prevent thundering herd against RegistryServer.
                std::unique_lock<std::mutex> discover_lock(_discover_mutex);
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    auto it = _method_hosts.find(method);
                    if (it != _method_hosts.end() && it->second->chooseHost(host, lb_key))
                    {
                        return true;
                    }
                }

                auto msg_req = MessageFactory::create<ServiceRequest>();
                msg_req->setId(UuidGenerator::next());
                msg_req->setMType(MType::REQ_SERVICE);
                msg_req->setMethod(method);
                msg_req->setOptype(ServiceOptype::SERVICE_DISCOVER);

                BaseMessage::ptr msg_rsp;
                if (!_call_manager->send(conn, msg_req, msg_rsp))
                {
                    ELOG("Service discovery request failed for method: %s", method.c_str());
                    return false;
                }
                auto service_rsp = std::dynamic_pointer_cast<ServiceResponse>(msg_rsp);
                if (!service_rsp)
                {
                    ELOG("Failed to cast discovery response to ServiceResponse!");
                    return false;
                }
                if (service_rsp->rcode() != RCode::RCODE_OK)
                {
                    ELOG("Service discovery error: %s", errReason(service_rsp->rcode()).c_str());
                    return false;
                }

                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _method_hosts.find(method);
                HostPool::ptr pool;
                if (it == _method_hosts.end())
                {
                    pool = std::make_shared<HostPool>(service_rsp->hosts(), _strategy);
                    _method_hosts[method] = pool;
                }
                else
                {
                    // Merge into existing pool so concurrent SERVICE_ONLINE pushes are never overwritten.
                    pool = it->second;
                    for (const auto &h : service_rsp->hosts())
                    {
                        pool->appendHost(h);
                    }
                }
                if (!pool->chooseHost(host, lb_key))
                {
                    ELOG("No available provider hosts for method: %s", method.c_str());
                    return false;
                }
                return true;
            }

            void onServiceNotification(const BaseConnection::ptr &conn, const ServiceRequest::ptr &msg)
            {
                (void)conn;
                auto optype = msg->optype();
                std::string method = msg->method();
                bool trigger_offline = false;

                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    if (optype == ServiceOptype::SERVICE_ONLINE)
                    {
                        auto it = _method_hosts.find(method);
                        if (it == _method_hosts.end())
                        {
                            auto pool = std::make_shared<HostPool>(_strategy);
                            pool->appendHost(msg->host());
                            _method_hosts[method] = pool;
                        }
                        else
                        {
                            it->second->appendHost(msg->host());
                        }
                    }
                    else if (optype == ServiceOptype::SERVICE_OFFLINE)
                    {
                        auto it = _method_hosts.find(method);
                        if (it != _method_hosts.end())
                        {
                            it->second->removeHost(msg->host());
                            trigger_offline = true;
                        }
                    }
                }

                if (trigger_offline && _offline_callback)
                {
                    _offline_callback(msg->host());
                }
            }

        private:
            OfflineCallback _offline_callback;
            LoadBalanceStrategy _strategy;
            std::mutex _discover_mutex;
            std::mutex _mutex;
            std::unordered_map<std::string, HostPool::ptr> _method_hosts;
            CallManager::ptr _call_manager;
        };
    } // namespace client
} // namespace rpc
